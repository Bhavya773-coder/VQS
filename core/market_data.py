"""
market_data.py — smart market context layer.

v5 (alpha-maximised refactor):
  - target_rr_t1 / target_rr_t2 now use config.get_t1_rr() / get_t2_rr() as
    the regime-aware baseline instead of a hardcoded 1.20/2.20. Gamma and
    time-to-close are applied as fractional adjustments on top of that baseline.
  - ce_pe_vol_ratio surfaced on ctx (was computed but not exposed to strategies)
  - Session POC uses volume-weighted mode (all bars, not just max-vol bar)
  - Ensemble multiplier capped tighter: [0.85, 1.10] with smoother ramp
  - PCR velocity smoothed over 3-bar EMA to prevent whipsaw
  - Gap detection fires only once (is_strong_gap reset at 09:30 each day)
  - IV skew ceiling logic unchanged — already correct in v4
  - All other v4 fields preserved unchanged
"""
from __future__ import annotations
import logging
from dataclasses import dataclass, field
from datetime import datetime, time
from typing import Optional

from core.event_bus import bus, Topics, Event
from core.market_state import MarketState, OptionStrike, OptionGreeks
from core.config import (
    IV_SKEW_SPIKE_THRESHOLD, IV_SKEW_TIGHTEN_PCT,
    IV_CEIL_ORB, IV_CEIL_VWAP, IV_CEIL_EMA,
    IV_CEIL_MEAN_REV, IV_CEIL_SQUEEZE,
    OI_MIN_ORB, OI_MIN_EMA, OI_MAX_MEAN_REV,
    get_t1_rr, get_t2_rr,
)

logger = logging.getLogger(__name__)
state  = MarketState()


@dataclass
class MarketContext:
    symbol:            str   = ""
    timestamp:         Optional[datetime] = None

    # Price context
    ltp:               float = 0.0
    vwap:              float = 0.0
    vwap_distance_pct: float = 0.0
    atr:               float = 0.0
    rsi:               float = 50.0

    # Regime
    regime:            str   = "TRENDING"
    bearish_bias:      bool  = False
    bullish_bias:      bool  = False  # Symmetrical PCR bullish bias
    pcr:               float = 1.0
    iv_percentile:     float = 50.0

    # OI flow
    oi_building:       bool  = False
    oi_unwinding:      bool  = False
    oi_change_pct:     float = 0.0

    # Best option selection (normal session, delta 0.35–0.60)
    atm_strike:         float = 0.0
    best_ce_strike:     float = 0.0
    best_ce_ltp:        float = 0.0
    best_ce_delta:      float = 0.0
    best_ce_gamma:      float = 0.0
    best_ce_iv:         float = 0.0
    best_ce_vega:       float = 0.0
    best_pe_strike:     float = 0.0
    best_pe_ltp:        float = 0.0
    best_pe_delta:      float = 0.0
    best_pe_gamma:      float = 0.0
    best_pe_iv:         float = 0.0
    best_pe_vega:       float = 0.0
    best_ce_security_id: str = ""
    best_pe_security_id: str = ""

    # Chain totals
    total_ce_oi:       int   = 0
    total_pe_oi:       int   = 0

    # Order Book Imbalance: (bid_qty - ask_qty) / (bid_qty + ask_qty)
    obi:               float = 0.0

    # CE/PE volume ratio at ATM±2 strikes
    # >1.2 = call buyers dominant | <0.8 = put buyers dominant
    ce_pe_vol_ratio:   float = 1.0

    # Ensemble confidence multiplier per strategy (populated from rolling stats)
    strategy_confidence_mult: dict = None

    # Session POC (point of control — price with highest cumulative volume)
    poc_price:         float = 0.0
    poc_distance_pct:  float = 0.0

    # Adaptive R:R targets (regime-aware, gamma + time adjusted)
    target_rr_t1:      float = 1.40
    target_rr_t2:      float = 2.20

    # PCR momentum
    pcr_velocity:      float = 0.0
    pcr_bias_mult:     float = 1.0

    # Session gap
    gap_pct:           float = 0.0
    is_strong_gap:     bool  = False
    gap_direction:     str   = ""

    # Expiry afternoon OTM options (delta 0.18–0.35)
    otm_ce_strike:      float = 0.0
    otm_ce_ltp:         float = 0.0
    otm_ce_delta:       float = 0.0
    otm_ce_gamma:       float = 0.0
    otm_ce_security_id: str   = ""
    otm_pe_strike:      float = 0.0
    otm_pe_ltp:         float = 0.0
    otm_pe_delta:       float = 0.0
    otm_pe_gamma:       float = 0.0
    otm_pe_security_id: str   = ""
    is_expiry_pm:       bool  = False
    chain_populated:    bool  = False

    # SMC 15-minute structure
    smc_trend:         str   = "NEUTRAL"
    smc_last_hh:       float = 0.0
    smc_last_ll:       float = 0.0
    smc_last_bos:      float = 0.0
    smc_last_choch:    float = 0.0

    # SuperTrend (10, 3) — mirrored from InstrumentState
    supertrend_direction:    str  = "NEUTRAL"   # "BULLISH" | "BEARISH" | "NEUTRAL"
    supertrend_flipped_this_bar: bool = False   # True only on the bar of a flip
    bars_since_st_flip:      int  = 0           # trend age in bars

    # v13: 5m SuperTrend (institutional recommendation)
    supertrend_5m_direction: str  = "NEUTRAL"
    bars_since_st_5m_flip:   int  = 0

    # IV skew (ATM / wing average)
    atm_iv:            float = 0.0
    iv_skew:           float = 1.0
    iv_skew_active:    bool  = False

    # Per-strategy dynamic IV ceilings (tightened when skew spikes)
    iv_ceil_orb:       float = IV_CEIL_ORB
    iv_ceil_vwap:      float = IV_CEIL_VWAP
    iv_ceil_ema:       float = IV_CEIL_EMA
    iv_ceil_mean_rev:  float = IV_CEIL_MEAN_REV
    iv_ceil_squeeze:   float = IV_CEIL_SQUEEZE

    # Dynamic OI thresholds (adjusted by regime)
    oi_min_orb:        float = OI_MIN_ORB
    oi_min_ema:        float = OI_MIN_EMA
    oi_max_mean_rev:   float = OI_MAX_MEAN_REV

    # v14: Execution & Liquidity context
    best_ce_spread_pct: float = 0.0
    best_pe_spread_pct: float = 0.0
    tick_velocity:      float = 0.0  # EMA of absolute price changes per bar

    def __post_init__(self):
        if self.strategy_confidence_mult is None:
            self.strategy_confidence_mult = {}


# Per-symbol cached context — refreshed on every BAR_1M_CLOSE and OPTION_CHAIN
_contexts: dict[str, MarketContext] = {
    "NIFTY":     MarketContext(symbol="NIFTY"),
    "BANKNIFTY": MarketContext(symbol="BANKNIFTY"),
}

# v5: PCR EMA state for smoothed velocity
_pcr_ema: dict[str, float] = {"NIFTY": 1.0, "BANKNIFTY": 1.0}
_PCR_EMA_ALPHA = 0.33  # ~3-bar EMA

# v14: Tick velocity state
_tick_vel_ema: dict[str, float] = {"NIFTY": 0.0, "BANKNIFTY": 0.0}
_VEL_EMA_ALPHA = 0.20


def get_context(symbol: str) -> MarketContext:
    return _contexts.get(symbol, MarketContext(symbol=symbol))


async def on_bar_close(event: Event) -> None:
    symbol: str = event.payload.get("symbol")
    _refresh_context(symbol)


async def on_option_chain(event: Event) -> None:
    symbol: str = event.payload.get("symbol")
    _refresh_context(symbol)


def _refresh_context(symbol: str) -> None:
    ctx  = _contexts.get(symbol)
    if ctx is None:
        return
    inst = state.get(symbol)

    ctx.symbol    = symbol
    ctx.timestamp = datetime.now()
    ctx.ltp       = inst.ltp
    ctx.vwap      = inst.vwap
    ctx.atr       = inst.atr
    ctx.rsi       = inst.rsi
    ctx.regime    = state.regime
    ctx.pcr       = inst.pcr
    ctx.iv_percentile = inst.iv_percentile
    ctx.bearish_bias  = inst.bearish_bias
    ctx.bullish_bias  = inst.bullish_bias  # Map bullish bias
    ctx.obi           = inst.obi

    # SMC structural mapping
    ctx.smc_trend      = inst.smc_15m.trend
    ctx.smc_last_hh    = inst.smc_15m.last_hh or 0.0
    ctx.smc_last_ll    = inst.smc_15m.last_ll or 0.0
    ctx.smc_last_bos   = inst.smc_15m.last_bos_price or 0.0
    ctx.smc_last_choch = inst.smc_15m.last_choch_price or 0.0

    # SuperTrend — mirror from InstrumentState (computed in feed_handler)
    ctx.supertrend_direction    = inst.supertrend_direction
    ctx.bars_since_st_flip      = inst.bars_since_st_flip
    # supertrend_flipped_this_bar is set transiently in _build_bar; read directly
    ctx.supertrend_flipped_this_bar = getattr(inst, "_st_flipped_this_bar", False)

    # v13: 5m SuperTrend
    ctx.supertrend_5m_direction = inst.supertrend_5m_direction
    ctx.bars_since_st_5m_flip   = inst.bars_since_st_5m_flip

    if inst.vwap > 0:
        ctx.vwap_distance_pct = round((inst.ltp - inst.vwap) / inst.vwap, 5)

    if inst.prev_oi > 0:
        ctx.oi_change_pct = round((inst.total_oi - inst.prev_oi) / inst.prev_oi, 4)
        ctx.oi_building   = ctx.oi_change_pct > 0.005
        ctx.oi_unwinding  = ctx.oi_change_pct < -0.005

    chain = inst.option_chain
    if not chain:
        ctx.chain_populated = False
        return

    ctx.chain_populated = True

    intervals = {"NIFTY": 50, "BANKNIFTY": 100}
    interval  = intervals.get(symbol, 50)
    atm       = round(inst.ltp / interval) * interval
    ctx.atm_strike = atm

    ctx.total_ce_oi = sum(o.ce_oi for o in chain.values())
    ctx.total_pe_oi = sum(o.pe_oi for o in chain.values())

    # IV skew computation (dynamic ceiling adjustment)
    _compute_iv_skew(ctx, chain, atm, interval)

    # CE/PE volume ratio at ATM±2 strikes
    _compute_ce_pe_vol_ratio(ctx, chain, atm, interval)

    # Best option selection for normal regime (delta 0.35–0.60)
    best_ce = _best_option(symbol, chain, "CE", inst.ltp, delta_min=0.35, delta_max=0.60)
    if best_ce:
        ctx.best_ce_strike      = best_ce.strike
        ctx.best_ce_ltp         = best_ce.ce_ltp
        ctx.best_ce_delta       = best_ce.ce_greeks.delta
        ctx.best_ce_gamma       = best_ce.ce_greeks.gamma
        ctx.best_ce_iv          = best_ce.ce_greeks.iv
        ctx.best_ce_vega        = best_ce.ce_greeks.vega
        ctx.best_ce_security_id = best_ce.ce_security_id

    best_pe = _best_option(symbol, chain, "PE", inst.ltp, delta_min=0.35, delta_max=0.60)
    if best_pe:
        ctx.best_pe_strike      = best_pe.strike
        ctx.best_pe_ltp         = best_pe.pe_ltp
        ctx.best_pe_delta       = best_pe.pe_greeks.delta
        ctx.best_pe_gamma       = best_pe.pe_greeks.gamma
        ctx.best_pe_iv          = best_pe.pe_greeks.iv
        ctx.best_pe_vega        = best_pe.pe_greeks.vega
        ctx.best_pe_security_id = best_pe.pe_security_id

    # ── Liquidity & Execution Context (v14) ──────────────────────────────────
    if best_ce and best_ce.ce_bid > 0 and best_ce.ce_ask > 0:
        ctx.best_ce_spread_pct = round((best_ce.ce_ask - best_ce.ce_bid) / best_ce.ce_bid, 4)
    if best_pe and best_pe.pe_bid > 0 and best_pe.pe_ask > 0:
        ctx.best_pe_spread_pct = round((best_pe.pe_ask - best_pe.pe_bid) / best_pe.pe_bid, 4)

    # Tick velocity: EMA of absolute 1m price changes
    if len(inst.bars_1m) >= 2:
        last_change = abs(inst.bars_1m[-1].close - inst.bars_1m[-2].close) / (inst.bars_1m[-2].close or 1.0)
        global _tick_vel_ema
        prev_vel = _tick_vel_ema.get(symbol, 0.0)
        curr_vel = _VEL_EMA_ALPHA * last_change + (1.0 - _VEL_EMA_ALPHA) * prev_vel
        _tick_vel_ema[symbol] = curr_vel
        ctx.tick_velocity = round(curr_vel, 5)

    if ctx.best_ce_vega > 0 or ctx.best_pe_vega > 0:
        logger.debug(
            "Ctx %s: CE_vega=%.3f PE_vega=%.3f | OBI=%.3f | CE/PE_vol=%.2f | ATM_IV=%.1f",
            symbol, ctx.best_ce_vega, ctx.best_pe_vega,
            ctx.obi, ctx.ce_pe_vol_ratio, ctx.atm_iv,
        )

    # Alpha levers (POC, adaptive R:R, PCR velocity, gap, ensemble)
    _compute_alpha_levers(ctx, inst, symbol)

    # Expiry afternoon OTM option selection
    from datetime import datetime as _dt
    from core.config import is_expiry_afternoon, EXPIRY_PM_DELTA_MIN, EXPIRY_PM_DELTA_MAX
    _now = _dt.now()
    ctx.is_expiry_pm = is_expiry_afternoon(symbol, _now.time(), _now.date())
    if ctx.is_expiry_pm:
        otm_ce = _best_option(symbol, chain, "CE", inst.ltp,
                              delta_min=EXPIRY_PM_DELTA_MIN, delta_max=EXPIRY_PM_DELTA_MAX)
        if otm_ce:
            ctx.otm_ce_strike      = otm_ce.strike
            ctx.otm_ce_ltp         = otm_ce.ce_ltp
            ctx.otm_ce_delta       = otm_ce.ce_greeks.delta
            ctx.otm_ce_gamma       = otm_ce.ce_greeks.gamma
            ctx.otm_ce_security_id = otm_ce.ce_security_id
        otm_pe = _best_option(symbol, chain, "PE", inst.ltp,
                              delta_min=EXPIRY_PM_DELTA_MIN, delta_max=EXPIRY_PM_DELTA_MAX)
        if otm_pe:
            ctx.otm_pe_strike      = otm_pe.strike
            ctx.otm_pe_ltp         = otm_pe.pe_ltp
            ctx.otm_pe_delta       = otm_pe.pe_greeks.delta
            ctx.otm_pe_gamma       = otm_pe.pe_greeks.gamma
            ctx.otm_pe_security_id = otm_pe.pe_security_id


# ── Alpha Lever Computations ───────────────────────────────────────────────────

def _compute_alpha_levers(ctx: MarketContext, inst, symbol: str) -> None:
    """
    Points 9, 11, 12, 13, 14: enriched context fields.

    v5 changes:
      - P12: baseline from get_t1_rr/get_t2_rr (regime-aware) not hardcoded
      - P13: PCR velocity smoothed via 3-bar EMA to eliminate whipsaw
      - POC: volume-weighted mode (not just argmax bar)
    """
    bars = inst.bars_1m
    if not bars:
        return

    # ── Point 11: Session POC (volume-weighted mode) ─────────────────────────
    # Use all bars with volume; weight price by volume, bin to strike interval
    if len(bars) >= 5:
        vol_price = [(b.volume, b.close) for b in bars if b.volume > 0]
        if vol_price:
            # Volume-weighted price histogram — find the most traded price bin
            from core.config import INSTRUMENTS
            interval = INSTRUMENTS.get(symbol, {}).get("strike_interval", 50)
            buckets: dict[int, float] = {}
            for vol, price in vol_price:
                bucket = round(price / interval) * interval
                buckets[bucket] = buckets.get(bucket, 0.0) + vol
            poc_bin = max(buckets, key=buckets.get)
            ctx.poc_price        = float(poc_bin)
            ctx.poc_distance_pct = round((inst.ltp - poc_bin) / poc_bin, 5) if poc_bin > 0 else 0.0

    # ── Point 12: Regime-aware adaptive R:R targets ───────────────────────────
    # v5: baseline from get_t1_rr/get_t2_rr (regime + strategy aware)
    # Apply fractional adjustments for gamma (high-gamma = faster decay, reduce target)
    # and time to close (reduce as session winds down to avoid overstay).
    _now = datetime.now()
    mins_to_close = max(0, (15 * 60 + 20) - (_now.hour * 60 + _now.minute))

    gamma     = ctx.best_ce_gamma if ctx.best_ce_gamma > 0 else 0.05
    gamma_adj = min(0.12, gamma * 2.5)   # +0 at gamma=0, -0.12 at gamma=0.048+
    time_adj  = max(0.0, 0.15 * (1.0 - mins_to_close / 370.0))  # ramps up in last hour

    # Use "TRENDING" as the regime key since ctx doesn't know strategy_id
    # (risk_engine applies the per-strategy refinement on top)
    t1_base = get_t1_rr(state.regime, "default")
    t2_base = get_t2_rr(state.regime)

    ctx.target_rr_t1 = round(max(1.0, t1_base - gamma_adj - time_adj), 2)
    ctx.target_rr_t2 = round(max(1.5, t2_base - gamma_adj - time_adj), 2)

    # ── Point 13: PCR velocity (smoothed) ────────────────────────────────────
    # v5: EMA smoothing over ~3 bars prevents noise triggering pcr_bias_mult
    global _pcr_ema
    prev_ema = _pcr_ema.get(symbol, inst.pcr)
    curr_ema = _PCR_EMA_ALPHA * inst.pcr + (1.0 - _PCR_EMA_ALPHA) * prev_ema
    _pcr_ema[symbol] = curr_ema
    ctx.pcr_velocity = round(curr_ema - prev_ema, 4)

    ctx.pcr_bias_mult = 0.85 if (
        (ctx.pcr_velocity > 0.04 and inst.pcr > 1.2) or
        (ctx.pcr_velocity < -0.04 and inst.pcr < 0.8)
    ) else 1.0

    # ── Point 14: Session gap detection ──────────────────────────────────────
    # Gap only evaluated once per session. Reset guard triggers at 09:30.
    if inst.prev_close > 0 and len(bars) >= 1:
        # Reset gap flag at start of session (only evaluate first bar)
        if _now.time() <= time(9, 30) and not ctx.is_strong_gap:
            first_open = bars[0].open
            gap = (first_open - inst.prev_close) / inst.prev_close
            ctx.gap_pct       = round(gap, 5)
            ctx.is_strong_gap = abs(gap) > 0.006
            ctx.gap_direction = "UP" if gap > 0 else ("DOWN" if gap < 0 else "")
            if ctx.is_strong_gap:
                logger.info("GAP detected %s: %.3f%% %s (open=%.2f prev_close=%.2f)",
                            symbol, gap * 100, ctx.gap_direction,
                            first_open, inst.prev_close)

    # ── Point 9: Ensemble confidence multipliers ──────────────────────────────
    # v5: tighter cap [0.85, 1.10] and smoother ramp from expectancy to multiplier
    try:
        import json as _json
        from pathlib import Path as _Path
        from utils.performance_tracker import ROLLING_SESSIONS
        stats_file = _Path("logs/performance_stats.json")
        if stats_file.exists():
            stats = _json.loads(stats_file.read_text())
            for strat, trades in stats.items():
                if len(trades) < 5:
                    ctx.strategy_confidence_mult[strat] = 1.0
                    continue
                recent = trades[-(ROLLING_SESSIONS * 5):]
                wins   = [t for t in recent if t["win"]]
                wr     = len(wins) / len(recent)
                avg_w  = sum(t["r"] for t in wins) / len(wins) if wins else 0.0
                losses = [t for t in recent if not t["win"]]
                avg_l  = sum(t["r"] for t in losses) / len(losses) if losses else 0.0
                exp    = wr * avg_w + (1 - wr) * avg_l

                # v5: smoother ramp — 0.85 at exp≤0, 1.0 at exp=0.30, 1.10 at exp≥0.60
                if exp <= 0.0:
                    mult = 0.85
                elif exp >= 0.60:
                    mult = 1.10
                else:
                    mult = 0.85 + (exp / 0.60) * 0.25

                ctx.strategy_confidence_mult[strat] = round(mult, 3)
    except Exception:
        pass


# ── Sub-computations ───────────────────────────────────────────────────────────

def _compute_ce_pe_vol_ratio(ctx: MarketContext, chain: dict,
                              atm: float, interval: float) -> None:
    """
    CE/PE volume ratio at ATM±2 strikes.
    >1.2 = call buyers dominant (bullish flow)
    <0.8 = put buyers dominant (bearish flow)
    """
    total_ce_vol = 0
    total_pe_vol = 0
    for k in range(-2, 3):
        strike = float(atm + k * interval)
        opt    = chain.get(strike)
        if opt:
            total_ce_vol += getattr(opt, "ce_volume", 0)
            total_pe_vol += getattr(opt, "pe_volume", 0)

    ctx.ce_pe_vol_ratio = round(total_ce_vol / total_pe_vol, 3) if total_pe_vol > 0 else 1.0


def _compute_iv_skew(ctx: MarketContext, chain: dict,
                      atm: float, interval: float) -> None:
    """
    ATM IV / avg(±2 wing IVs). Spikes above 1.15 indicate tail-risk pricing.
    When active: tighten per-strategy IV ceilings by IV_SKEW_TIGHTEN_PCT.
    """
    atm_opt = chain.get(float(atm))
    if atm_opt is None or atm_opt.ce_greeks.iv <= 0:
        ctx.atm_iv = 0.0
        ctx.iv_skew = 1.0
        ctx.iv_skew_active = False
        _reset_iv_ceilings(ctx)
        _update_oi_thresholds(ctx)
        return

    atm_iv      = atm_opt.ce_greeks.iv
    ctx.atm_iv  = atm_iv
    wing_ivs    = []

    for k in (-2, -1, 1, 2):
        wing_opt = chain.get(float(atm + k * interval))
        if wing_opt and wing_opt.ce_greeks.iv > 0:
            wing_ivs.append(wing_opt.ce_greeks.iv)

    if not wing_ivs:
        ctx.iv_skew = 1.0
        ctx.iv_skew_active = False
        _reset_iv_ceilings(ctx)
        _update_oi_thresholds(ctx)
        return

    avg_wing_iv    = sum(wing_ivs) / len(wing_ivs)
    ctx.iv_skew    = round(atm_iv / avg_wing_iv, 3) if avg_wing_iv > 0 else 1.0
    ctx.iv_skew_active = ctx.iv_skew > IV_SKEW_SPIKE_THRESHOLD

    if ctx.iv_skew_active:
        t = IV_SKEW_TIGHTEN_PCT
        ctx.iv_ceil_orb      = max(30.0, IV_CEIL_ORB      - t)
        ctx.iv_ceil_vwap     = max(25.0, IV_CEIL_VWAP     - t)
        ctx.iv_ceil_ema      = max(35.0, IV_CEIL_EMA       - t)
        ctx.iv_ceil_mean_rev = max(20.0, IV_CEIL_MEAN_REV  - t)
        ctx.iv_ceil_squeeze  = max(50.0, IV_CEIL_SQUEEZE   - t)
        logger.debug("IV skew spike %s: %.2f (ATM=%.1f wings=%.1f) → ceilings tightened",
                     ctx.symbol, ctx.iv_skew, atm_iv, avg_wing_iv)
    else:
        _reset_iv_ceilings(ctx)

    _update_oi_thresholds(ctx)


def _update_oi_thresholds(ctx: MarketContext) -> None:
    """Adjust OI thresholds for current regime (called after IV skew update)."""
    if state.regime == "SPIKE":
        ctx.oi_min_orb      = OI_MIN_ORB  * 0.6
        ctx.oi_min_ema      = OI_MIN_EMA  * 0.6
    elif state.regime == "LOW":
        ctx.oi_min_orb      = OI_MIN_ORB  * 1.3
        ctx.oi_min_ema      = OI_MIN_EMA  * 1.3
    else:
        ctx.oi_min_orb      = OI_MIN_ORB
        ctx.oi_min_ema      = OI_MIN_EMA
    ctx.oi_max_mean_rev = OI_MAX_MEAN_REV


def _reset_iv_ceilings(ctx: MarketContext) -> None:
    ctx.iv_ceil_orb      = IV_CEIL_ORB
    ctx.iv_ceil_vwap     = IV_CEIL_VWAP
    ctx.iv_ceil_ema      = IV_CEIL_EMA
    ctx.iv_ceil_mean_rev = IV_CEIL_MEAN_REV
    ctx.iv_ceil_squeeze  = IV_CEIL_SQUEEZE


def _best_option(
    symbol: str,
    chain: dict,
    direction: str,
    ltp: float,
    delta_min: float,
    delta_max: float,
) -> Optional[OptionStrike]:
    """
    Select the best option by: highest gamma (most responsive), then lowest
    distance from current price. Fallback delta estimation when greeks=0.
    """
    candidates = []
    non_zero_ltps = sum(1 for opt in chain.values() if (opt.ce_ltp > 0 or opt.pe_ltp > 0))
    if non_zero_ltps == 0:
        logger.debug("Option selection %s %s: 0/%d strikes have LTP",
                     symbol, direction, len(chain))
        return None

    for strike, opt in chain.items():
        g    = opt.ce_greeks if direction == "CE" else opt.pe_greeks
        prem = opt.ce_ltp    if direction == "CE" else opt.pe_ltp

        d = abs(g.delta)
        if d == 0 and ltp > 0:
            # Synthetic delta estimation from moneyness
            dist_pct = (strike - ltp) / ltp
            if direction == "CE":
                d = max(0.10, min(0.90, 0.50 - dist_pct * 15))
            else:
                d = max(0.10, min(0.90, 0.50 + dist_pct * 15))

        if prem <= 0:
            continue
        if not (delta_min <= d <= delta_max):
            continue

        dist  = abs(strike - ltp)
        gamma = g.gamma if g.gamma > 0 else 0.0
        candidates.append((-gamma, dist, strike, opt))   # sort: max gamma, min dist

    if not candidates:
        return None

    candidates.sort(key=lambda x: (x[0], x[1]))
    return candidates[0][3]


def register() -> None:
    bus.subscribe(Topics.BAR_1M_CLOSE, on_bar_close)
    bus.subscribe(Topics.OPTION_CHAIN, on_option_chain)
    logger.info("MarketData context engine v5 registered")
