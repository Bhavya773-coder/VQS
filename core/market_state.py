"""
market_state.py — thread-safe shared snapshot of live market data.

v5 (production) + v13 integration:
  - VectorizedOptionMatrix: pre-allocated numpy float32/int32 arrays for the
    option chain (31 strikes). Replaces pure-dict iteration for PCR, spread,
    and OI velocity calculations without touching the existing option_chain dict
    API. All downstream modules continue to read inst.option_chain as before;
    the numpy arrays are an additional parallel fast-path for analytics only.
  - security_id_index: O(1) str→int map for tick dispatch (spec requirement).
  - smc_15m_prev field: latched snapshot for one-bar-lag SMC fix (funnel v15).
  - All v5 API preserved: InstrumentState fields, MarketState.get(),
    MarketState.update(), MarketState.update_vix/regime(), save/load_state().

v3: OptionStrike now carries ce_security_id and pe_security_id
    populated from the instrument master CSV at session start.
    These are the contract security IDs passed to dhan.place_order().

v4 (production update):
  - InstrumentState.obi: Order Book Imbalance score computed from depth
  - InstrumentState.cumulative_delta: now actually populated by feed_handler
"""
from __future__ import annotations
import logging
import threading
from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, List, Optional, Tuple

import numpy as np  # required for VectorizedOptionMatrix pre-allocation

logger = logging.getLogger(__name__)


@dataclass
class OptionGreeks:
    delta: float = 0.0
    gamma: float = 0.0
    theta: float = 0.0
    vega:  float = 0.0
    iv:    float = 0.0


@dataclass
class OptionStrike:
    strike:           float = 0.0
    ce_ltp:           float = 0.0
    pe_ltp:           float = 0.0
    ce_bid:           float = 0.0
    ce_ask:           float = 0.0
    pe_bid:           float = 0.0
    pe_ask:           float = 0.0
    ce_oi:            int   = 0
    pe_oi:            int   = 0
    ce_volume:        int   = 0
    pe_volume:        int   = 0
    ce_greeks:        OptionGreeks = field(default_factory=OptionGreeks)
    pe_greeks:        OptionGreeks = field(default_factory=OptionGreeks)
    # Security IDs for order placement — populated from instrument master CSV
    ce_security_id:   str = ""
    pe_security_id:   str = ""



# ── VectorizedOptionMatrix ─────────────────────────────────────────────────────
# Pre-allocated contiguous float32/int32 numpy arrays for 31-strike option chains.
#
# Purpose: fast, lock-free analytics paths (PCR via np.sum, spread EMA, OI
# velocity) that run in the analytics worker without iterating the option_chain
# dict on every tick.  The dict (inst.option_chain) is NOT replaced — it remains
# the authoritative data structure for all strategy and market_data modules.
# These arrays are a parallel fast-path populated in feed_handler alongside the
# existing dict update.
#
# security_id_index (O(1) lookup):
#   Maps broker string security_id → (array_index: int, side: str).
#   Populated once at session boot from instrument_master. After boot, tick
#   dispatch uses only integer index lookups — no string comparisons in the
#   hot path, meeting the spec requirement for zero dict lookups per tick.

class VectorizedOptionMatrix:
    """31-strike pre-allocated numpy slab for fast analytics path."""

    STRIKES_COUNT: int = 31

    def __init__(self) -> None:
        n = self.STRIKES_COUNT
        self.strikes:   np.ndarray = np.zeros(n, dtype=np.float32)
        self.ce_ltp:    np.ndarray = np.zeros(n, dtype=np.float32)
        self.pe_ltp:    np.ndarray = np.zeros(n, dtype=np.float32)
        self.ce_bid:    np.ndarray = np.zeros(n, dtype=np.float32)
        self.pe_bid:    np.ndarray = np.zeros(n, dtype=np.float32)
        self.ce_ask:    np.ndarray = np.zeros(n, dtype=np.float32)
        self.pe_ask:    np.ndarray = np.zeros(n, dtype=np.float32)
        self.ce_oi:     np.ndarray = np.zeros(n, dtype=np.int32)
        self.pe_oi:     np.ndarray = np.zeros(n, dtype=np.int32)
        self.ce_delta:  np.ndarray = np.zeros(n, dtype=np.float32)
        self.pe_delta:  np.ndarray = np.zeros(n, dtype=np.float32)
        # Per-strike gamma arrays — populated from option_chain_loader greeks.
        # Required for correct GEX: GEX = sum((ce_gamma - pe_gamma) * oi * lot_size * spot)
        self.ce_gamma:  np.ndarray = np.zeros(n, dtype=np.float32)
        self.pe_gamma:  np.ndarray = np.zeros(n, dtype=np.float32)
        # O(1) dispatch map: security_id_str -> (array_index, "CE"|"PE")
        # Populated once at session boot by instrument_master / feed_handler.
        # Never mutated during live trading — read-only after init.
        self.security_id_index: Dict[str, Tuple[int, str]] = {}

    def pcr(self) -> float:
        """Vectorized PCR = sum(pe_oi) / sum(ce_oi). O(31) single SIMD op."""
        total_ce = int(np.sum(self.ce_oi))
        total_pe = int(np.sum(self.pe_oi))
        return round(total_pe / total_ce, 4) if total_ce > 0 else 1.0

    def atm_spread_pct(self, atm_index: int, side: str) -> float:
        """Bid-ask spread % for a given strike index. side='CE' or 'PE'."""
        if side == "CE":
            bid, ask = float(self.ce_bid[atm_index]), float(self.ce_ask[atm_index])
        else:
            bid, ask = float(self.pe_bid[atm_index]), float(self.pe_ask[atm_index])
        if bid <= 0:
            return 0.0
        return round((ask - bid) / bid, 5)

    def net_gex(self, lot_size: int, spot: float) -> float:
        """
        Net Gamma Exposure (GEX) across all 31 strikes.

        Formula: GEX = sum( (ce_gamma[i] * ce_oi[i] - pe_gamma[i] * pe_oi[i])
                            * lot_size * spot )  for i in 0..30

        All operations are NumPy SIMD — single vectorized pass over 31 elements.
        No Python loops, no dynamic allocations.

        Sign convention (dealer perspective):
          Positive GEX → dealers are long gamma → they sell rallies / buy dips
                        → self-stabilising market behaviour.
          Negative GEX → dealers are short gamma → they chase moves → acceleration.

        Note: gamma values come from option_chain_loader.py greeks populated every
        3-min chain refresh. Between refreshes the values are stale but directionally
        correct for regime classification purposes.

        Returns 0.0 if spot <= 0 or no gamma data is populated yet.
        """
        if spot <= 0 or lot_size <= 0:
            return 0.0
        # Vectorized subtraction then dot: (N,) arrays, single BLAS call
        # Clean NaNs to prevent mathematical propagation failures
        ce_gamma_clean = np.nan_to_num(self.ce_gamma)
        pe_gamma_clean = np.nan_to_num(self.pe_gamma)
        ce_oi_clean = np.nan_to_num(self.ce_oi).astype(np.float32)
        pe_oi_clean = np.nan_to_num(self.pe_oi).astype(np.float32)
        net = (ce_gamma_clean * ce_oi_clean - pe_gamma_clean * pe_oi_clean)
        res = float(np.sum(net))
        return res * lot_size * spot if not np.isnan(res) else 0.0


@dataclass
class OHLCBar:
    open:      float = 0.0
    high:      float = 0.0
    low:       float = 0.0
    close:     float = 0.0
    volume:    int   = 0
    oi:        int   = 0
    vwap:      float = 0.0
    timestamp: Optional[datetime] = None


@dataclass
class OrderBookLevel:
    price:    float
    quantity: int


@dataclass
class MarketStructure:
    trend: str = "NEUTRAL"  # BULLISH, BEARISH, NEUTRAL
    last_hh: Optional[float] = None
    last_hl: Optional[float] = None
    last_lh: Optional[float] = None
    last_ll: Optional[float] = None
    last_bos_price: Optional[float] = None
    last_choch_price: Optional[float] = None
    change_of_character: bool = False
    pending_break: Optional[Tuple[float, str]] = None
    bos_count_since_choch: int = 0        # v6: patched by trend_classifier
    change_of_character_direction: str = ""  # "BULLISH" or "BEARISH" — direction of last CHoCH

    # v10: Pending CHoCH confirmation (2-BOS requirement)
    # When a CHoCH fires, trend does NOT flip immediately.
    # It flips only after 2 confirmed BOS in the new direction.
    # pending_choch_direction: the direction the CHoCH wants to flip to
    # pending_choch_bos_count: how many BOS have confirmed in that direction since CHoCH
    pending_choch_direction: str = ""   # "BULLISH" or "BEARISH"
    pending_choch_bos_count: int = 0    # BOS confirmations toward pending direction
    confirmed_trend: str = "NEUTRAL"    # trend that requires 2-BOS confirmation
                                        # This is what signal_funnel should read,
                                        # not .trend (which flips on single CHoCH)


@dataclass
class InstrumentState:
    symbol:           str   = ""
    ltp:              float = 0.0
    prev_close:       float = 0.0
    vwap:             float = 0.0
    total_oi:         int   = 0
    prev_oi:          int   = 0
    oi_snapshot_time: Optional[datetime] = None
    total_volume:     int   = 0
    atr:              float = 0.0
    rsi:              float = 50.0
    ema_fast:         float = 0.0
    ema_slow:         float = 0.0
    bb_upper:         float = 0.0
    bb_lower:         float = 0.0
    iv_percentile:    float = 50.0
    pcr:              float = 1.0
    bearish_bias:     bool  = False
    bullish_bias:     bool  = False  # Symmetrical bullish bias from PCR
    bars_1m:          List[OHLCBar]             = field(default_factory=list)
    bars_5m:          List[OHLCBar]             = field(default_factory=list)
    bars_15m:         List[OHLCBar]             = field(default_factory=list)
    warmup_bars:      List[OHLCBar]             = field(default_factory=list)
    option_chain:     Dict[float, OptionStrike] = field(default_factory=dict)
    bid_book:         List[OrderBookLevel]       = field(default_factory=list)
    ask_book:         List[OrderBookLevel]       = field(default_factory=list)
    # obi: Order Book Imbalance = (bid_qty - ask_qty) / (bid_qty + ask_qty)
    # Range -1.0 (all ask) to +1.0 (all bid). Computed in feed_handler._handle_full().
    obi:              float = 0.0
    # cumulative_delta: running buy_vol - sell_vol since session start.
    # Populated in feed_handler._handle_tick(). Resets when feed reconnects.
    cumulative_delta: float = 0.0
    # SMC fields (1m and 15m)
    smc_1m:  MarketStructure = field(default_factory=MarketStructure)
    smc_15m: MarketStructure = field(default_factory=MarketStructure)
    # v13 SMC lag fix: previous-bar smc_15m snapshot latched by feed_handler
    # before update_structure() overwrites smc_15m on bar-close.
    # signal_funnel reads this field so the SMC factor always reflects the
    # confirmed structure of the completed bar, not the one written at the same
    # millisecond as funnel evaluation. None on cold start → fallback to smc_15m.
    smc_15m_prev: Optional[MarketStructure] = field(default=None)

    # Vectorized numpy chain: parallel fast-path for analytics (PCR, spread, OI
    # velocity). Does NOT replace option_chain dict — strategies still use that.
    vec_chain: VectorizedOptionMatrix = field(default_factory=VectorizedOptionMatrix)

    # SuperTrend (10, 3) — computed in feed_handler._build_bar on every bar close
    supertrend:           float = 0.0          # current ST line value (1m)
    supertrend_direction: str   = "NEUTRAL"    # "BULLISH" | "BEARISH" | "NEUTRAL"
    bars_since_st_flip:   int   = 0            # bars elapsed since last direction change

    # v13: 5m SuperTrend (institutional recommendation)
    supertrend_5m:           float = 0.0
    supertrend_5m_direction: str   = "NEUTRAL"
    bars_since_st_5m_flip:   int   = 0

    @property
    def smc_trend(self) -> str:
        """
        Returns aligned structural trend. 
        Requires both 1m and 15m timeframes to agree, otherwise returns NEUTRAL.
        """
        if self.smc_1m.trend == self.smc_15m.trend:
            return self.smc_1m.trend
        return "NEUTRAL"


class MarketState:
    _instance: Optional["MarketState"] = None
    _lock = threading.Lock()

    def __new__(cls) -> "MarketState":
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._init()
        return cls._instance

    def _init(self) -> None:
        self._write_lock = threading.RLock()
        self.vix:                float = 15.0
        self.regime:             str   = "TRENDING"
        self.regime_locked_bars: int   = 0
        self.session_pnl:        float = 0.0
        self.global_bias:        float = 0.0  # -1.0 to +1.0 (Macro Sentiment)
        self.open_positions:     Dict[str, dict] = {}
        self.kill_switch_active: bool  = False
        self.last_tick_time:     Optional[datetime] = None
        self.instruments: Dict[str, InstrumentState] = {
            "NIFTY":     InstrumentState(symbol="NIFTY"),
            "BANKNIFTY": InstrumentState(symbol="BANKNIFTY"),
        }
        self._state_file = "market_state_cache.json"
        self.load_state()

    def load_state(self) -> None:
        import json, os
        if not os.path.exists(self._state_file):
            return
        try:
            with open(self._state_file, "r") as f:
                data = json.load(f)
                
                # Check if cache is from a previous day
                updated_at_str = data.get("updated_at")
                if updated_at_str:
                    updated_at = datetime.fromisoformat(updated_at_str)
                    if updated_at.date() < datetime.now().date():
                        logger.info("MarketState: Cache is from a previous day (%s). Clearing for new session.", 
                                    updated_at.date())
                        self.session_pnl = 0.0
                        self.open_positions = {}
                        return

                self.session_pnl = data.get("session_pnl", 0.0)
                self.open_positions = data.get("open_positions", {})

                # Reconstruct Signal objects from dicts
                from core.signal import Signal
                for tid, pos in self.open_positions.items():
                    if isinstance(pos.get("signal"), dict):
                        pos["signal"] = Signal.from_dict(pos["signal"])

                logger.info("MarketState: Loaded %d open positions and ₹%.2f P&L from cache",
                            len(self.open_positions), self.session_pnl)
        except Exception as e:
            logger.error("Failed to load state cache: %s", e)

    def save_state(self) -> None:
        import json
        try:
            with self._write_lock:
                persist_pos = {}
                for tid, pos in self.open_positions.items():
                    p = pos.copy()
                    from core.signal import Signal
                    if isinstance(p.get("signal"), Signal):
                        p["signal"] = p["signal"].to_dict()
                    persist_pos[tid] = p

            data = {
                "session_pnl":    self.session_pnl,
                "open_positions": persist_pos,
                "updated_at":     datetime.now().isoformat()
            }
            with open(self._state_file, "w") as f:
                json.dump(data, f, indent=2)
        except Exception as e:
            logger.error("Failed to save state cache: %s", e)

    def update(self, symbol: str, **kwargs) -> None:
        with self._write_lock:
            inst = self.instruments[symbol]
            for k, v in kwargs.items():
                if hasattr(inst, k):
                    setattr(inst, k, v)
            self.last_tick_time = datetime.now()

    def update_vix(self, vix: float) -> None:
        with self._write_lock:
            self.vix = vix

    def update_regime(self, regime: str) -> None:
        with self._write_lock:
            self.regime = regime
            self.regime_locked_bars = 0

    # ── Prev-close persistence cache ──────────────────────────────────────────
    _PREV_CLOSE_CACHE = "prev_close_cache.json"

    def save_prev_close_cache(self) -> None:
        """
        Persist current prev_close values for all instruments to a lightweight
        JSON file.  Written by warmup_loader after each successful load.
        Read back on next boot when the daily API is unavailable (e.g., Sunday).
        """
        import json
        try:
            data = {
                sym: inst.prev_close
                for sym, inst in self.instruments.items()
                if inst.prev_close > 0
            }
            if data:
                data["_saved_at"] = datetime.now().isoformat()
                with open(self._PREV_CLOSE_CACHE, "w") as f:
                    json.dump(data, f, indent=2)
        except Exception as exc:
            logger.debug("save_prev_close_cache failed: %s", exc)

    def _load_cached_prev_close(self, symbol: str) -> float:
        """
        Return the last persisted prev_close for a symbol, or 0.0 if unavailable.
        """
        import json, os
        try:
            if not os.path.exists(self._PREV_CLOSE_CACHE):
                return 0.0
            with open(self._PREV_CLOSE_CACHE) as f:
                data = json.load(f)
            val = float(data.get(symbol, 0.0))
            if val > 0:
                saved_at = data.get("_saved_at", "unknown")
                logger.info("prev_close cache: %s=%.2f (saved %s)", symbol, val, saved_at)
            return val
        except Exception as exc:
            logger.debug("_load_cached_prev_close failed: %s", exc)
            return 0.0

    def record_pnl(self, pnl: float) -> None:
        with self._write_lock:
            self.session_pnl += pnl
            self.save_state()

    def get_total_mtm(self) -> float:
        """
        Calculates total P&L including unrealized MTM.
        Total = Realized session_pnl + Unrealized (current_premium - entry_premium).
        """
        unrealized = 0.0
        with self._write_lock:
            for tid, pos in self.open_positions.items():
                if pos.get("closing", False): continue
                entry = pos.get("entry_premium", 0.0)
                qty   = pos.get("remaining_lots", 0) * pos.get("signal", {}).get("lot_size", 0)
                if qty == 0:
                    qty = pos.get("signal", {}).get("final_lots", 0) * pos.get("signal", {}).get("lot_size", 0)
                
                sig = pos["signal"]
                symbol = sig.get("instrument") if isinstance(sig, dict) else sig.instrument
                inst = self.instruments.get(symbol)
                if not inst: continue
                
                direction = sig.get("direction") if isinstance(sig, dict) else sig.direction
                strike = float(sig.get("strike") if isinstance(sig, dict) else sig.strike)
                opt = inst.option_chain.get(strike)
                if opt:
                    ltp = opt.ce_ltp if direction == "CE" else opt.pe_ltp
                    if ltp > 0:
                        unrealized += (ltp - entry) * qty
        return round(self.session_pnl + unrealized, 2)

    def add_position(self, trade_id: str, pos_data: dict) -> None:
        with self._write_lock:
            self.open_positions[trade_id] = pos_data
            self.save_state()

    def remove_position(self, trade_id: str) -> None:
        with self._write_lock:
            if trade_id in self.open_positions:
                self.open_positions.pop(trade_id)
                self.save_state()

    def get(self, symbol: str) -> InstrumentState:
        return self.instruments[symbol]
