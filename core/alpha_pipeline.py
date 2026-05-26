"""
signals/alpha_pipeline.py — Tick-Granular Microstructural Alpha Extraction.

Spec reference: Section 3, Module 4 (Microstructural Alpha Extraction).

Architecture relationship with hft_pipeline.py
───────────────────────────────────────────────
hft_pipeline  = bar-granular analytics (1-minute resolution, NumPy/GPU batch).
alpha_pipeline = tick-granular analytics (sub-second resolution, raw streaming).

Both write results to vec_chain scalar fields (different fields, no collision).
Neither module imports the other — all communication flows through shared state
(inst.vec_chain) and the event bus.

Indicators implemented
──────────────────────

1. Premium VWAP — per option contract (security_id level).
   Formula:  VWAP = Σ(premium_t × vol_proxy_t) / Σ(vol_proxy_t)
   Vol proxy: abs(OI_change) per tick (OI delta as trade-size proxy — standard
   practice for Indian index options where exchange doesn't stream tick volume
   at the contract level through the WebSocket feed).
   Also absorbs ce_volume / pe_volume from the 3-minute REST chain refresh,
   which does carry actual traded volume per strike.
   Granularity: individual security_id (per strike, per side).
   Resets: daily session start via reset_session().

2. OI Unwinding Velocity — 10-second rolling window on raw OI ticks.
   Formula:  vel = (OI_t − OI_{t−10s}) / Δt   (contracts per second)
   Spec requires 10-SECOND window from streaming telemetry, not 1-minute bars.
   hft_pipeline's _oi_history uses 10 BAR (10-minute) window — different metric.
   This module uses a time-stamped deque of OI events and reads only those
   within the last OI_VELOCITY_WINDOW_SECONDS seconds.
   Positive: OI accumulating (fresh positions).
   Negative: OI unwinding (covering / liquidation).

3. Premium Elasticity Coefficient (PEC) — per option contract.
   Formula:  PEC = Δ% option_premium / Δ% spot_index
   PEC > PEC_MOMENTUM_THRESHOLD (1.5):  option LEADS spot → institutional
       accumulation or gamma squeeze underway. High-conviction signal.
   PEC ≈ 1.0:  option tracks spot normally (delta-driven behaviour).
   PEC < 1/PEC_MOMENTUM_THRESHOLD (0.67): option LAGS spot → premium compression,
       likely fade setup or liquidity withdrawal.
   PEC is undefined when spot move < PEC_MIN_SPOT_MOVE_PCT (noise filter).
   Computed separately for CE and PE contracts at ATM strike.

4. Order Book Pressure Gradient — 5-level depth matrix.
   Formula:  Pressure = Σ bid_qty_k / Σ ask_qty_k   for k = 1..DEPTH_LEVELS
   Uses inst.bid_book and inst.ask_book (List[OrderBookLevel]) populated by
   feed_handler._handle_full() from the Full Data WebSocket packet.
   hft_pipeline.compute_pressure_gradient() reads vec_chain.ce_bid[0] (Level-1
   only).  This implementation reads the full L2 book for DEPTH_LEVELS levels.

Event bus wiring
────────────────
  OPTION_TICK  → on_option_tick()   [per-contract tick: ltp, oi, bid, ask]
  OI_SNAPSHOT  → on_oi_snapshot()   [index-level OI change event]
  TICK         → on_index_tick()    [spot index tick: used for PEC denominator]
  OPTION_CHAIN → on_option_chain()  [chain refresh: absorbs REST volume data]

Integration in main.py
───────────────────────
  from signals import alpha_pipeline
  ...
  alpha_pipeline.register()

Output: vec_chain scalar fields (written every tick, read by signal_funnel/risk_engine)
  inst.vec_chain.premium_vwap_ce   float  CE ATM premium VWAP
  inst.vec_chain.premium_vwap_pe   float  PE ATM premium VWAP
  inst.vec_chain.oi_vel_10s        float  10-second OI velocity (contracts/s)
  inst.vec_chain.pec_ce            float  PEC for CE contract
  inst.vec_chain.pec_pe            float  PEC for PE contract
  inst.vec_chain.depth_pressure    float  5-level bid/ask ratio (index instrument)
"""
from __future__ import annotations

import logging
import os
import sys
from collections import defaultdict, deque
from datetime import datetime
from typing import Dict, Optional, Tuple

from core.event_bus  import bus, Topics, Event
from core.market_data import get_context
from core.market_state import MarketState
from core.config import (
    INSTRUMENTS,
    CPU_AFFINITY_ANALYTICS,
    PEC_MIN_SPOT_MOVE_PCT,
    OI_VELOCITY_WINDOW_SECONDS,
    PREMIUM_VWAP_MIN_TICKS,
    OI_UNWIND_THRESHOLD,
    PEC_MOMENTUM_THRESHOLD,
    DEPTH_LEVELS,
)

logger = logging.getLogger(__name__)
state  = MarketState()


# ─────────────────────────────────────────────────────────────────────────────
# Per-Contract Premium VWAP State
# ─────────────────────────────────────────────────────────────────────────────
# Keyed by (symbol, security_id).
# Each entry: {"cum_pv": float, "cum_vol": float, "tick_count": int}
#
# Design note on volume proxy:
#   Dhan's WebSocket option ticks do not carry per-tick trade volume for
#   individual contracts.  The standard industry proxy for Indian index options
#   is abs(OI_delta) — a contract that traded must have changed OI unless it
#   was a spread against an existing position.  The 3-minute REST chain refresh
#   supplies actual ce_volume/pe_volume which is reconciled here.
#   A minimum weight of 1 (unit tick) is applied when OI is zero to avoid
#   complete stagnation on illiquid strikes.

PremiumVwapState = Dict[str, dict]   # key = (symbol, security_id)
_prem_vwap: PremiumVwapState = defaultdict(
    lambda: {"cum_pv": 0.0, "cum_vol": 0.0, "tick_count": 0}
)


def _prem_vwap_key(symbol: str, security_id: str) -> str:
    return f"{symbol}:{security_id}"


def _update_prem_vwap(symbol: str, security_id: str,
                      premium: float, oi_change_abs: int) -> None:
    """
    Update running Premium VWAP for one contract.
    Called on every OPTION_TICK event.

    vol_weight = max(oi_change_abs, 1)   — unit-weight floor prevents stagnation.
    """
    if premium <= 0:
        return
    vol_weight = max(oi_change_abs, 1)
    key = _prem_vwap_key(symbol, security_id)
    s = _prem_vwap[key]
    s["cum_pv"]     += premium * vol_weight
    s["cum_vol"]    += vol_weight
    s["tick_count"] += 1


def get_contract_premium_vwap(symbol: str, security_id: str) -> float:
    """
    Return current Premium VWAP for a specific contract.
    Returns 0.0 if fewer than PREMIUM_VWAP_MIN_TICKS ticks have been received.
    """
    key = _prem_vwap_key(symbol, security_id)
    s   = _prem_vwap.get(key)
    if not s or s["tick_count"] < PREMIUM_VWAP_MIN_TICKS:
        return 0.0
    cum_vol = s["cum_vol"]
    return round(s["cum_pv"] / cum_vol, 2) if cum_vol > 0 else 0.0


# ─────────────────────────────────────────────────────────────────────────────
# OI Velocity — 10-Second Rolling Window
# ─────────────────────────────────────────────────────────────────────────────
# Keyed by symbol. Each deque entry: (datetime, oi_value).
# Velocity = (latest_oi - oldest_oi_within_window) / elapsed_seconds.

_oi_tick_history: Dict[str, deque] = {
    sym: deque() for sym in INSTRUMENTS
}
_oi_tick_history["NIFTY_TOTAL"]     = deque()   # summed chain OI
_oi_tick_history["BANKNIFTY_TOTAL"] = deque()


def _oi_velocity_10s(symbol: str) -> float:
    """
    Compute OI velocity over the rolling OI_VELOCITY_WINDOW_SECONDS window.

    Returns contracts/second.  Positive = accumulation.  Negative = unwinding.
    Returns 0.0 when fewer than 2 OI events are in the window.
    """
    now    = datetime.now()
    hist   = _oi_tick_history.get(symbol)
    if hist is None or len(hist) < 2:
        return 0.0

    # Prune entries older than the window
    cutoff = now.timestamp() - OI_VELOCITY_WINDOW_SECONDS
    while hist and hist[0][0].timestamp() < cutoff:
        hist.popleft()

    if len(hist) < 2:
        return 0.0

    oldest_ts, oldest_oi = hist[0]
    latest_ts, latest_oi = hist[-1]
    elapsed = (latest_ts - oldest_ts).total_seconds()
    if elapsed <= 0:
        return 0.0

    velocity = (latest_oi - oldest_oi) / elapsed
    return round(velocity, 1)


# ─────────────────────────────────────────────────────────────────────────────
# Premium Elasticity Coefficient (PEC)
# ─────────────────────────────────────────────────────────────────────────────
# Tracks consecutive (spot_ltp, atm_ce_ltp, atm_pe_ltp) pairs to compute PEC.
# PEC is a ratio of percentage changes — requires a baseline reading per session.

class _PecTracker:
    """
    Maintains a rolling pair of (prev_spot, prev_ce_ltp, prev_pe_ltp) snapshots
    per symbol.  Computes PEC on every OPTION_TICK that updates the ATM contract.
    """
    __slots__ = ("prev_spot", "prev_ce", "prev_pe", "pec_ce", "pec_pe",
                 "last_update_ts")

    def __init__(self) -> None:
        self.prev_spot: float = 0.0
        self.prev_ce:   float = 0.0
        self.prev_pe:   float = 0.0
        self.pec_ce:    float = 0.0
        self.pec_pe:    float = 0.0
        self.last_update_ts: Optional[datetime] = None

    def update(self, spot: float, ce_ltp: float, pe_ltp: float) -> None:
        """
        Compute PEC_CE and PEC_CE from consecutive snapshots.

        PEC_CE = (Δ% ce_ltp) / (Δ% spot)
        PEC_PE = (Δ% pe_ltp) / (|Δ% spot|)   [PE moves opposite direction to CE]

        Only computes when |Δ% spot| >= PEC_MIN_SPOT_MOVE_PCT.
        Values are accumulated with a 3-tick EMA to reduce noise.
        """
        if self.prev_spot <= 0:
            # First snapshot — just store baseline
            self.prev_spot = spot
            self.prev_ce   = ce_ltp
            self.prev_pe   = pe_ltp
            self.last_update_ts = datetime.now()
            return

        d_spot = (spot - self.prev_spot) / self.prev_spot if self.prev_spot > 0 else 0.0

        if abs(d_spot) < PEC_MIN_SPOT_MOVE_PCT:
            # Spot move too small — update baseline but don't emit noise PEC
            self.prev_spot = spot
            self.prev_ce   = ce_ltp if ce_ltp > 0 else self.prev_ce
            self.prev_pe   = pe_ltp if pe_ltp > 0 else self.prev_pe
            return

        # CE: option should move in same direction as spot
        if self.prev_ce > 0 and ce_ltp > 0:
            d_ce_pct = (ce_ltp - self.prev_ce) / self.prev_ce
            raw_pec_ce = d_ce_pct / d_spot  # both same sign for ITM CE
            # 3-tick EMA smoothing (α = 0.4)
            self.pec_ce = round(0.4 * raw_pec_ce + 0.6 * self.pec_ce, 4)

        # PE: option moves OPPOSITE to spot (negative delta)
        if self.prev_pe > 0 and pe_ltp > 0:
            d_pe_pct = (pe_ltp - self.prev_pe) / self.prev_pe
            # Use abs(d_spot) so PEC_PE is positive when PE moves as expected
            raw_pec_pe = d_pe_pct / abs(d_spot)
            # PE LAGS: for a down move, pe_ltp rises → d_pe_pct > 0, PEC_PE > 0
            self.pec_pe = round(0.4 * raw_pec_pe + 0.6 * self.pec_pe, 4)

        self.prev_spot = spot
        self.prev_ce   = ce_ltp if ce_ltp > 0 else self.prev_ce
        self.prev_pe   = pe_ltp if pe_ltp > 0 else self.prev_pe
        self.last_update_ts = datetime.now()


_pec_trackers: Dict[str, _PecTracker] = {
    sym: _PecTracker() for sym in INSTRUMENTS
}


# ─────────────────────────────────────────────────────────────────────────────
# 5-Level Order Book Pressure Gradient
# ─────────────────────────────────────────────────────────────────────────────

def compute_depth_pressure(symbol: str) -> float:
    """
    5-Level Order Book Pressure Gradient from inst.bid_book / inst.ask_book.

    Formula (spec Section 3 Module 4):
        Pressure = Σ bid_qty_k / Σ ask_qty_k   for k = 1..DEPTH_LEVELS

    Data source: inst.bid_book / inst.ask_book — List[OrderBookLevel] populated
    by feed_handler._handle_full() from the Full Data WebSocket packet.
    These are the 5 best bid and 5 best ask levels on the INDEX instrument.

    This is distinct from hft_pipeline.compute_pressure_gradient() which reads
    Level-1 only from the vec_chain ce_bid/ce_ask arrays.

    Returns 1.0 (neutral) when order book is empty or not yet populated.
    > 1.0 → net bid pressure (bullish absorption).
    < 1.0 → net ask pressure (offer-side dominance / distribution).
    """
    inst = state.get(symbol)
    if not inst or not inst.bid_book or not inst.ask_book:
        return 1.0

    bid_levels = inst.bid_book[:DEPTH_LEVELS]
    ask_levels = inst.ask_book[:DEPTH_LEVELS]

    if not bid_levels or not ask_levels:
        return 1.0

    total_bid = sum(lvl.quantity for lvl in bid_levels)
    total_ask = sum(lvl.quantity for lvl in ask_levels)

    if total_ask <= 0:
        return 1.0
    return round(total_bid / total_ask, 4)


# ─────────────────────────────────────────────────────────────────────────────
# Per-thread affinity (mirrors pattern in feed_handler, risk_engine, execution_engine)
# ─────────────────────────────────────────────────────────────────────────────

def _pin_affinity(cores: list, role: str) -> None:
    """
    Per-thread CPU affinity pin (advisory, non-blocking on failure).

    On Linux, os.sched_setaffinity(0, cores) targets the calling thread only.
    On other platforms, falls back to psutil process-level (best effort).
    Core list sourced from config.py — single source of truth across all modules.
    """
    try:
        if sys.platform.startswith("linux"):
            os.sched_setaffinity(0, set(cores))
            logger.info("Affinity [thread]: %s → cores %s", role, cores)
        else:
            import psutil as _psutil
            _psutil.Process().cpu_affinity(cores)
            logger.info("Affinity [process-fallback]: %s → cores %s", role, cores)
    except Exception as exc:
        logger.warning("Affinity pin skipped for %s: %s", role, exc)


# ─────────────────────────────────────────────────────────────────────────────
# Event Handlers
# ─────────────────────────────────────────────────────────────────────────────

async def on_option_tick(event: Event) -> None:
    """
    Per-contract option tick handler.  Publishes OPTION_TICK from feed_handler
    after every update to option_chain state.

    Payload: {symbol, security_id, strike, direction, ltp, oi, bid, ask, timestamp}

    Updates:
      - Premium VWAP per-contract (using abs(OI delta) as volume proxy).
      - PEC tracker when tick is for the ATM contract.
      - vec_chain scalar fields: premium_vwap_ce/pe, pec_ce/pe.
    """
    p          = event.payload
    symbol     = p.get("symbol", "")
    sec_id     = p.get("security_id", "")
    direction  = p.get("direction", "")
    ltp        = float(p.get("ltp", 0.0))
    oi         = int(p.get("oi", 0))
    timestamp  = p.get("timestamp")

    if symbol not in INSTRUMENTS or ltp <= 0:
        return

    inst = state.get(symbol)
    if not inst:
        return

    # Track per-contract premium VWAP
    # OI change as volume proxy: diff against last known OI in option_chain
    strike_f = float(p.get("strike", 0.0))
    prev_oi  = 0
    if strike_f in inst.option_chain:
        s_obj   = inst.option_chain[strike_f]
        prev_oi = s_obj.ce_oi if direction == "CE" else s_obj.pe_oi
    oi_change_abs = abs(oi - prev_oi) if oi > 0 and prev_oi > 0 else 0
    _update_prem_vwap(symbol, sec_id, ltp, oi_change_abs)

    # Determine if this tick is the ATM contract for PEC and vec_chain writes
    ctx = get_context(symbol)
    is_atm_ce = (direction == "CE" and sec_id == ctx.best_ce_security_id)
    is_atm_pe = (direction == "PE" and sec_id == ctx.best_pe_security_id)

    vec = inst.vec_chain

    if is_atm_ce:
        vwap_val = get_contract_premium_vwap(symbol, sec_id)
        if vwap_val > 0:
            vec.premium_vwap_ce = vwap_val

    if is_atm_pe:
        vwap_val = get_contract_premium_vwap(symbol, sec_id)
        if vwap_val > 0:
            vec.premium_vwap_pe = vwap_val

    # PEC update when either ATM contract ticks
    if is_atm_ce or is_atm_pe:
        spot  = inst.ltp
        ce_ltp = ctx.best_ce_ltp if ctx.best_ce_ltp > 0 else 0.0
        pe_ltp = ctx.best_pe_ltp if ctx.best_pe_ltp > 0 else 0.0
        tracker = _pec_trackers.get(symbol)
        if tracker and spot > 0:
            tracker.update(spot, ce_ltp, pe_ltp)
            vec.pec_ce = tracker.pec_ce
            vec.pec_pe = tracker.pec_pe


async def on_oi_snapshot(event: Event) -> None:
    """
    Index-level OI snapshot event.  Published by feed_handler when total_oi
    changes on an index tick.

    Payload: {symbol, oi, prev_oi, timestamp}

    Updates the 10-second rolling OI deque for velocity computation.
    """
    p      = event.payload
    symbol = p.get("symbol", "")
    oi     = int(p.get("oi", 0))
    ts     = p.get("timestamp", datetime.now())

    if symbol not in _oi_tick_history:
        return

    hist = _oi_tick_history[symbol]
    hist.append((ts, oi))

    # Prune entries beyond the time window (keep memory bounded)
    cutoff = ts.timestamp() - OI_VELOCITY_WINDOW_SECONDS * 2
    while hist and hist[0][0].timestamp() < cutoff:
        hist.popleft()

    # Write result to vec_chain
    velocity = _oi_velocity_10s(symbol)
    inst = state.get(symbol)
    if inst:
        inst.vec_chain.oi_vel_10s = velocity

    if velocity < OI_UNWIND_THRESHOLD:
        logger.info(
            "alpha_pipeline [%s]: OI UNWIND detected — vel=%.0f contracts/s "
            "(threshold=%d)",
            symbol, velocity, OI_UNWIND_THRESHOLD,
        )


async def on_index_tick(event: Event) -> None:
    """
    Index spot tick.  Triggers 5-level depth pressure recomputation and
    PEC baseline update.

    Payload: {symbol, ltp, volume, oi, buy_volume, sell_volume, timestamp}
    """
    p      = event.payload
    symbol = p.get("symbol", "")
    ltp    = float(p.get("ltp", 0.0))

    if symbol not in INSTRUMENTS or ltp <= 0:
        return

    inst = state.get(symbol)
    if not inst:
        return

    # 5-level depth pressure (reads inst.bid_book/ask_book updated by _handle_full)
    pressure = compute_depth_pressure(symbol)
    inst.vec_chain.depth_pressure = pressure


async def on_option_chain(event: Event) -> None:
    """
    Option chain REST refresh (every 3 minutes).
    Absorbs ce_volume/pe_volume from the REST response into the Premium VWAP
    state for ATM±1 strikes, reconciling the higher-quality volume data against
    the OI-proxy accumulated between refreshes.
    """
    p      = event.payload
    symbol = p.get("symbol", "")

    if symbol not in INSTRUMENTS:
        return

    ctx  = get_context(symbol)
    inst = state.get(symbol)
    if not inst or not inst.option_chain:
        return

    atm   = ctx.atm_strike
    if atm <= 0:
        return

    cfg      = INSTRUMENTS.get(symbol, {})
    interval = cfg.get("strike_interval", 50)

    # Reconcile ce_volume/pe_volume for ATM±1 strikes
    for k in (-1, 0, 1):
        strike = atm + k * interval
        opt    = inst.option_chain.get(float(strike))
        if not opt:
            continue

        # CE
        if opt.ce_security_id and opt.ce_volume > 0 and opt.ce_ltp > 0:
            key = _prem_vwap_key(symbol, opt.ce_security_id)
            s   = _prem_vwap[key]
            # Reconcile: add the REST volume weighted at current LTP
            # Only update if REST volume > what we've accumulated from OI proxy
            rest_vol = opt.ce_volume
            if rest_vol > s["cum_vol"]:
                s["cum_pv"]     = opt.ce_ltp * rest_vol
                s["cum_vol"]    = float(rest_vol)
                s["tick_count"] = max(s["tick_count"], PREMIUM_VWAP_MIN_TICKS)

        # PE
        if opt.pe_security_id and opt.pe_volume > 0 and opt.pe_ltp > 0:
            key = _prem_vwap_key(symbol, opt.pe_security_id)
            s   = _prem_vwap[key]
            rest_vol = opt.pe_volume
            if rest_vol > s["cum_vol"]:
                s["cum_pv"]     = opt.pe_ltp * rest_vol
                s["cum_vol"]    = float(rest_vol)
                s["tick_count"] = max(s["tick_count"], PREMIUM_VWAP_MIN_TICKS)

    logger.debug(
        "alpha_pipeline [%s]: chain reconciliation complete — "
        "ATM CE VWAP=%.2f  ATM PE VWAP=%.2f",
        symbol,
        get_contract_premium_vwap(symbol, ctx.best_ce_security_id),
        get_contract_premium_vwap(symbol, ctx.best_pe_security_id),
    )


# ─────────────────────────────────────────────────────────────────────────────
# Session Reset
# ─────────────────────────────────────────────────────────────────────────────

def reset_session() -> None:
    """
    Clear all intraday state.  Call from main.py at session start or after
    engine restart.
    """
    _prem_vwap.clear()
    for sym in list(_oi_tick_history.keys()):
        _oi_tick_history[sym].clear()
    for tracker in _pec_trackers.values():
        tracker.prev_spot = 0.0
        tracker.prev_ce   = 0.0
        tracker.prev_pe   = 0.0
        tracker.pec_ce    = 0.0
        tracker.pec_pe    = 0.0
        tracker.last_update_ts = None
    logger.info("alpha_pipeline: session state reset")


# ─────────────────────────────────────────────────────────────────────────────
# Diagnostic / Signal Output Helpers
# ─────────────────────────────────────────────────────────────────────────────

def get_alpha_snapshot(symbol: str) -> dict:
    """
    Return a dict of all alpha metrics for a symbol.
    Used by signal_funnel and risk_engine for gating decisions.
    Reads from vec_chain scalar fields — zero computation cost.
    """
    inst = state.get(symbol)
    if not inst:
        return {}
    vec = inst.vec_chain
    return {
        "premium_vwap_ce":  getattr(vec, "premium_vwap_ce",  0.0),
        "premium_vwap_pe":  getattr(vec, "premium_vwap_pe",  0.0),
        "oi_vel_10s":       getattr(vec, "oi_vel_10s",       0.0),
        "pec_ce":           getattr(vec, "pec_ce",           0.0),
        "pec_pe":           getattr(vec, "pec_pe",           0.0),
        "depth_pressure":   getattr(vec, "depth_pressure",   1.0),
    }


def is_premium_above_vwap(symbol: str, direction: str) -> bool:
    """
    True if the current ATM premium is trading above its session Premium VWAP.
    Used as a hard pass-gate in signal_funnel (spec Section 3 Module 5):
    'If entry request fails to pass a mandatory structural filter such as
    entering long momentum when the option contract premium is trading beneath
    its own Premium VWAP base, the engine must drop the signal.'
    """
    ctx  = get_context(symbol)
    inst = state.get(symbol)
    if not inst or not ctx:
        return True   # permissive on cold start

    if direction == "CE":
        current_ltp = ctx.best_ce_ltp
        sec_id      = ctx.best_ce_security_id
    else:
        current_ltp = ctx.best_pe_ltp
        sec_id      = ctx.best_pe_security_id

    if not sec_id or current_ltp <= 0:
        return True   # no data → permissive

    pvwap = get_contract_premium_vwap(symbol, sec_id)
    if pvwap <= 0:
        return True   # VWAP not yet reliable (fewer than PREMIUM_VWAP_MIN_TICKS)

    return current_ltp >= pvwap


def is_oi_unwinding(symbol: str) -> bool:
    """
    True if 10-second OI velocity is below OI_UNWIND_THRESHOLD.
    Significant OI unwinding can override a bearish signal for PE:
    if call writers are covering (oi_vel < threshold), PE is confirmed.
    """
    inst = state.get(symbol)
    if not inst:
        return False
    return getattr(inst.vec_chain, "oi_vel_10s", 0.0) < OI_UNWIND_THRESHOLD


def pec_signal(symbol: str, direction: str) -> str:
    """
    Classify PEC for the given direction into a tradeable signal label.

    Returns one of:
      "LEADING"  — option is pricing in a move before spot confirms it.
                   High-conviction entry signal.
      "TRACKING" — option tracking spot normally (delta-driven).
      "LAGGING"  — option premium compression / liquidity withdrawal.
                   Fade signal or reduce confidence.
      "NEUTRAL"  — insufficient data.
    """
    inst = state.get(symbol)
    if not inst:
        return "NEUTRAL"

    vec = inst.vec_chain
    pec = getattr(vec, "pec_ce" if direction == "CE" else "pec_pe", 0.0)

    if pec == 0.0:
        return "NEUTRAL"
    if pec >= PEC_MOMENTUM_THRESHOLD:
        return "LEADING"
    if pec <= 1.0 / PEC_MOMENTUM_THRESHOLD:
        return "LAGGING"
    return "TRACKING"


# ─────────────────────────────────────────────────────────────────────────────
# Extend VectorizedOptionMatrix with alpha scalar result fields
# ─────────────────────────────────────────────────────────────────────────────

def _extend_vec_chain() -> None:
    """
    Attach alpha result scalar fields to VectorizedOptionMatrix at module load.
    Idempotent — checks _alpha_extended guard before patching.

    These fields are written here and read by signal_funnel / risk_engine without
    those modules importing alpha_pipeline (avoids circular dependency).
    """
    from core.market_state import VectorizedOptionMatrix as _VM
    if not hasattr(_VM, "_alpha_extended"):
        _orig_init = _VM.__init__

        def _patched_init(self, *args, **kwargs) -> None:
            _orig_init(self, *args, **kwargs)
            # Premium VWAP (tick-granular per-contract, ATM CE/PE)
            self.premium_vwap_ce: float = 0.0
            self.premium_vwap_pe: float = 0.0
            # 10-second OI velocity (contracts/second, + = accumulation)
            self.oi_vel_10s:      float = 0.0
            # Premium Elasticity Coefficient
            self.pec_ce:          float = 0.0
            self.pec_pe:          float = 0.0
            # 5-level order book pressure ratio (bid/ask quantity)
            self.depth_pressure:  float = 1.0

        _VM.__init__      = _patched_init
        _VM._alpha_extended = True


_extend_vec_chain()


# ─────────────────────────────────────────────────────────────────────────────
# Registration
# ─────────────────────────────────────────────────────────────────────────────

def register() -> None:
    """
    Register alpha pipeline with the event bus and apply advisory CPU affinity.

    Subscribes to:
      Topics.OPTION_TICK  — per-contract option ticks (Premium VWAP, PEC)
      Topics.OI_SNAPSHOT  — index OI changes (10-second OI velocity)
      Topics.TICK         — index spot ticks (5-level depth pressure, PEC baseline)
      Topics.OPTION_CHAIN — chain REST refresh (volume reconciliation)

    CPU affinity: CPU_AFFINITY_ANALYTICS = [2,3,4,5] (P-Cores 1 & 2 HT pairs).
    """
    _pin_affinity(CPU_AFFINITY_ANALYTICS, "ANALYTICS/alpha_pipeline")
    bus.subscribe(Topics.OPTION_TICK,  on_option_tick)
    bus.subscribe(Topics.OI_SNAPSHOT,  on_oi_snapshot)
    bus.subscribe(Topics.TICK,         on_index_tick)
    bus.subscribe(Topics.OPTION_CHAIN, on_option_chain)
    logger.info("alpha_pipeline: microstructural analytics registered")
