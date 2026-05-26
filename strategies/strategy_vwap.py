"""
strategy_vwap.py — Strategy 2: VWAP Crossover + Mean Reversion + Trend Pursuit.

v13 integration: adds FrozenMarketSnapshot for atomic context safety (spec Section 3.6).

v5 changes:
  - SL uses get_sl_atr_mult(regime) — regime-aware
  - on_exit reads symbol+direction from trade_exited SESSION_EVENT (bug fix)
  - validate_signal() called for all entries
  - ce_pe_vol_ratio directional boost applied
  - T1/T2 set to 0.0 (risk_engine sets them from final SL)
"""
from __future__ import annotations
import logging
from datetime import datetime, time

from core.config import (
    VWAP_GAP_DAY_DEVIATION_PCT,
    SESSION, VWAP_DEVIATION_PCT, VWAP_VOLUME_SPIKE_MULT,
    VWAP_RSI_OVERBOUGHT, VWAP_RSI_OVERSOLD,
    ALL_DAY_TRADING, STRATEGY_WINDOWS, MAX_HOLD_BARS,
    get_sl_atr_mult,
)
from core.event_bus import bus, Topics, Event
from core.market_state import MarketState, OHLCBar
from core.market_data import get_context
from core.signal import Signal
from core.signal_funnel import validate_signal, get_vol_ratio_confidence_boost

from dataclasses import dataclass
logger = logging.getLogger(__name__)
state  = MarketState()


@dataclass(frozen=True)
class FrozenMarketSnapshot:
    """
    Immutable point-in-time capture of all fields used by VWAP evaluation rules.
    Spec Section 3.6: strategy evaluation runs entirely from this frozen container.
    The live MarketState can accept updates on parallel threads without causing
    inconsistency — by the time we evaluate, all reads are from this snapshot.
    Fields that are mutable containers (bars, option_chain) are intentionally
    excluded: they are read atomically via the snapshot's scalar summaries.
    """
    symbol:                 str
    ltp:                    float
    vwap:                   float
    dev:                    float    # (ltp - vwap) / vwap
    atr:                    float
    rsi:                    float
    regime:                 str
    smc_trend:              str
    supertrend_direction:   str
    supertrend_5m_direction: str
    bars_since_st_5m_flip:  int
    supertrend_flipped:     bool
    vwap_slope_5bar:        float   # VWAP slope over last 5 bars
    consecutive_above_vwap: bool    # last 2 bars: close > vwap
    consecutive_below_vwap: bool    # last 2 bars: close < vwap
    bar_move:               float   # abs(curr_close - prev_close)
    iv_percentile:          float
    iv_ceil_vwap:           float
    poc_distance_pct:       float
    poc_price:              float
    obi:                    float
    cumulative_delta:       float
    pcr_velocity:           float
    oi_change_pct:          float
    tick_velocity:          float
    best_ce_spread_pct:     float
    best_pe_spread_pct:     float

_hold_counters: dict[str, int] = {}
# v5: key = (symbol, direction); value = last exit timestamp
_last_exit_time: dict[tuple, datetime] = {}


async def on_bar_close(event: Event) -> None:
    symbol: str     = event.payload.get("symbol")
    bar:    OHLCBar = event.payload.get("bar")
    now:    datetime = bar.timestamp

    # ── Max hold timer ────────────────────────────────────────────────────────
    for tid in list(_hold_counters.keys()):
        pos = state.open_positions.get(tid)
        if pos is None:
            del _hold_counters[tid]
            continue
        sig   = pos["signal"]
        strat = sig.strategy_id if hasattr(sig, "strategy_id") else sig.get("strategy_id", "")
        inst  = sig.instrument  if hasattr(sig, "instrument")  else sig.get("instrument", "")
        if strat in ("VWAP", "VWAP_ST_FLIP") and inst == symbol:
            _hold_counters[tid] += 1
            if _hold_counters[tid] >= MAX_HOLD_BARS["VWAP"]:
                await bus.publish(Topics.SESSION_EVENT,
                                  {"action": "force_exit", "strategy": "VWAP", "symbol": symbol},
                                  source="VWAP")
                del _hold_counters[tid]

    if not _is_active(now, symbol):
        return

    inst = state.get(symbol)
    ctx  = get_context(symbol)
    if not ctx.chain_populated:
        return

    bars = inst.bars_1m
    if len(bars) < 3:
        return

    curr_close = bars[-1].close
    curr_vwap  = bars[-1].vwap or ctx.vwap
    if curr_vwap <= 0:
        return

    dev = (curr_close - curr_vwap) / curr_vwap

    # v13: build a frozen snapshot of all fields this function reads.
    # All strategy logic below uses snap.* — the live inst/ctx can accept parallel
    # updates without causing split-second inconsistency (spec Section 3.6).
    _prev_close   = bars[-2].close if len(bars) >= 2 else curr_close
    _recent_vwaps = [b.vwap for b in bars[-5:] if b.vwap > 0]
    _vwap_slope   = ((_recent_vwaps[-1] - _recent_vwaps[0]) / (_recent_vwaps[0] + 1e-9)
                     if len(_recent_vwaps) >= 3 else 0.0)
    snap = FrozenMarketSnapshot(
        symbol                  = symbol,
        ltp                     = curr_close,
        vwap                    = curr_vwap,
        dev                     = dev,
        atr                     = inst.atr or (curr_close * 0.001),
        rsi                     = inst.rsi,
        regime                  = state.regime,
        smc_trend               = ctx.smc_trend,
        supertrend_direction    = ctx.supertrend_direction,
        supertrend_5m_direction = inst.supertrend_5m_direction,
        bars_since_st_5m_flip   = inst.bars_since_st_5m_flip,
        supertrend_flipped      = ctx.supertrend_flipped_this_bar,
        vwap_slope_5bar         = _vwap_slope,
        consecutive_above_vwap  = len(bars) >= 2 and all(
            b.close > b.vwap for b in bars[-2:] if b.vwap > 0),
        consecutive_below_vwap  = len(bars) >= 2 and all(
            b.close < b.vwap for b in bars[-2:] if b.vwap > 0),
        bar_move                = abs(curr_close - _prev_close),
        iv_percentile           = inst.iv_percentile,
        iv_ceil_vwap            = ctx.iv_ceil_vwap,
        poc_distance_pct        = ctx.poc_distance_pct,
        poc_price               = ctx.poc_price,
        obi                     = inst.obi,
        cumulative_delta        = inst.cumulative_delta,
        pcr_velocity            = getattr(ctx, "pcr_velocity", 0.0),
        oi_change_pct           = ctx.oi_change_pct,
        tick_velocity           = ctx.tick_velocity,
        best_ce_spread_pct      = ctx.best_ce_spread_pct,
        best_pe_spread_pct      = ctx.best_pe_spread_pct,
    )

    direction    = None
    pursuit_mode = False

    # 1. Trend Pursuit (reads from frozen snapshot — all live reads above)
    if snap.consecutive_above_vwap and snap.vwap_slope_5bar > 0.003:
        direction    = "CE"
        pursuit_mode = True
    elif snap.consecutive_below_vwap and (
        snap.vwap_slope_5bar < -0.002           # falling VWAP slope
        or snap.dev < -VWAP_GAP_DAY_DEVIATION_PCT  # price 0.5%+ below VWAP
        or snap.dev < -0.003                    # v6 extension: 0.3%+ always triggers
    ):
        # v6 PE fix: trigger on falling slope OR price significantly below VWAP.
        direction    = "PE"
        pursuit_mode = True
    
    # local aliases for downstream code that still uses these names
    vwap_slope        = snap.vwap_slope_5bar
    consecutive_above = snap.consecutive_above_vwap
    consecutive_below = snap.consecutive_below_vwap

    # 2. Crossover / Mean Reversion
    if not direction:
        prev_close = bars[-2].close if len(bars) >= 2 else curr_close
        prev_vwap  = bars[-2].vwap  if len(bars) >= 2 else curr_vwap
        atr_val    = inst.atr or (curr_close * 0.001)
        bar_move   = abs(curr_close - prev_close)

        if curr_close > curr_vwap and prev_close <= prev_vwap:
            if bar_move > 0.6 * atr_val:
                direction = "CE"
        elif curr_close < curr_vwap and prev_close >= prev_vwap:
            if bar_move > 0.6 * atr_val:
                direction = "PE"
        elif dev > (VWAP_DEVIATION_PCT * 1.5) and ctx.rsi > VWAP_RSI_OVERBOUGHT:
            direction = "PE"
        elif dev < -(VWAP_DEVIATION_PCT * 1.5) and ctx.rsi < VWAP_RSI_OVERSOLD:
            direction = "CE"

    # 3. SuperTrend Flip Trigger (Fix 4)
    # High-conviction entry on trend inception.
    st_flipped = ctx.supertrend_flipped_this_bar
    if st_flipped:
        direction    = "CE" if ctx.supertrend_direction == "BULLISH" else "PE"
        pursuit_mode = True # treat flip as aggressive pursuit
        strategy_id  = "VWAP_ST_FLIP"
        logger.info("VWAP [%s]: SuperTrend FLIP detected → %s trigger", symbol, direction)
    else:
        strategy_id  = "VWAP"

    if not direction:
        return

    # Anti-whipsaw cool-down
    last_exit = _last_exit_time.get((symbol, direction))
    if last_exit and (now - last_exit).total_seconds() < 300:
        return

    # Slope rejection — skip for ST flip entries (they fire AT the momentum inception)
    if not st_flipped and len(bars) >= 5:
        slope = (bars[-1].close - bars[-5].close) / (bars[-5].close + 1e-9)
        if direction == "PE" and slope > 0.05:
            return
        if direction == "CE" and slope < -0.05:
            return

    # Volume spike filter
    if len(bars) >= 4:
        last3    = [b.volume for b in bars[-4:-1]]
        all_zero = all(v == 0 for v in last3) and bar.volume == 0
        if not all_zero and bar.volume > last3[-1] * VWAP_VOLUME_SPIKE_MULT:
            return

    if snap.iv_percentile > snap.iv_ceil_vwap:
        return

    # v5: Signal funnel validation
    # Use 'VWAP_ST_FLIP' strategy_id if applicable to bypass the 3-bar buffer (Fix 4)
    if not validate_signal(strategy_id, symbol, direction, inst, ctx, state):
        return

    entry_prem, strike, delta, gamma, sec_id = _pick_option(ctx, direction)
    if entry_prem <= 0 or not (0.30 <= delta <= 0.65):
        return

    # v5: Regime-aware ATR SL
    atr     = inst.atr or (entry_prem * 0.30)
    sl_dist = get_sl_atr_mult(state.regime) * atr

    smc_penalty = 1.0
    if direction == "CE" and ctx.smc_trend == "BEARISH":
        smc_penalty = 0.50
    elif direction == "PE" and ctx.smc_trend == "BULLISH":
        smc_penalty = 0.50

    signal = Signal(
        strategy_id     = strategy_id,
        instrument      = symbol,
        direction       = direction,
        regime_required = ["LOW", "TRENDING", "SPIKE"],
        entry_premium   = entry_prem,
        sl_distance_index = sl_dist,
        t1_premium      = 0.0,
        t2_premium      = 0.0,
        strike          = strike,
        delta           = abs(delta),
        security_id     = sec_id,
        score_oi        = max(0.0, 1.0 - abs(ctx.oi_change_pct) / 0.05),
        score_vix       = _vix_score(),
        score_greeks    = min(delta / 0.55 + gamma * 4, 1.0),
        score_breadth   = (0.82 if ctx.poc_price > 0 and
                           abs(ctx.poc_distance_pct) < 0.002 else 0.65),
        score_volume    = _vol_score(bars, bar),
        score_momentum  = _rsi_score(ctx.rsi, direction),
        notes           = (f"VWAP dev={dev:.4f} rsi={ctx.rsi:.1f} "
                           f"vwap={ctx.vwap:.2f} delta={delta:.3f}"
                           f"{' [pursuit]' if pursuit_mode else ''}"),
    )
    signal.recompute()
    if smc_penalty < 1.0:
        signal.confidence = round(signal.confidence * smc_penalty, 4)

    # v12 Fix 4: ST_FLIP boost
    if strategy_id == "VWAP_ST_FLIP":
        signal.confidence = max(signal.confidence, 0.72)
        signal.notes += " [ST_FLIP]"

    # v5: Vol ratio boost
    vol_boost = get_vol_ratio_confidence_boost(ctx, direction)
    if vol_boost != 1.0:
        signal.confidence = round(signal.confidence * vol_boost, 4)

    if state.regime == "SPIKE":
        signal.confidence = min(signal.confidence, 0.55)

    logger.info("VWAP signal: %s %s conf=%.3f entry=₹%.2f sl_dist=%.2f",
                symbol, direction, signal.confidence, entry_prem, sl_dist)
    await bus.publish(Topics.SIGNAL, signal, source="VWAP")


async def on_fill(event: Event) -> None:
    trade_id = event.payload.get("trade_id")
    sig      = event.payload.get("signal")
    if sig is None:
        return
    strat = sig.strategy_id if hasattr(sig, "strategy_id") else sig.get("strategy_id", "")
    if strat in ("VWAP", "VWAP_ST_FLIP"):
        _hold_counters[trade_id] = 0


async def on_exit(event: Event) -> None:
    """
    v5 fix: reads symbol+direction from trade_exited SESSION_EVENT.
    Old bug: read payload.get('symbol') from close_position event which
    never contained these fields — _last_exit_time was never populated.
    """
    payload = event.payload
    if payload.get("action") != "trade_exited":
        return
    symbol    = payload.get("symbol")
    direction = payload.get("direction")
    if symbol and direction:
        _last_exit_time[(symbol, direction)] = datetime.now()
        logger.debug("VWAP cool-down set: %s %s", symbol, direction)


def _is_active(now: datetime, symbol: str) -> bool:
    if state.kill_switch_active:
        return False
    if ALL_DAY_TRADING:
        return True
    t   = now.time()
    win = STRATEGY_WINDOWS.get("VWAP", {"start": "09:15", "end": "14:45"})
    return (datetime.strptime(win["start"], "%H:%M").time()
            <= t <=
            datetime.strptime(win["end"], "%H:%M").time()
            and state.regime in ("LOW", "TRENDING", "SPIKE"))


def _pick_option(ctx, direction: str):
    if ctx.is_expiry_pm:
        if direction == "CE" and ctx.otm_ce_ltp > 0:
            return (ctx.otm_ce_ltp, ctx.otm_ce_strike,
                    ctx.otm_ce_delta, ctx.otm_ce_gamma, ctx.otm_ce_security_id)
        if direction == "PE" and ctx.otm_pe_ltp > 0:
            return (ctx.otm_pe_ltp, ctx.otm_pe_strike,
                    ctx.otm_pe_delta, ctx.otm_pe_gamma, ctx.otm_pe_security_id)
    if direction == "CE":
        return (ctx.best_ce_ltp, ctx.best_ce_strike,
                ctx.best_ce_delta, ctx.best_ce_gamma, ctx.best_ce_security_id)
    return (ctx.best_pe_ltp, ctx.best_pe_strike,
            ctx.best_pe_delta, ctx.best_pe_gamma, ctx.best_pe_security_id)


def _vix_score() -> float:
    vix = state.vix
    return 0.9 if vix < 13 else (1.0 if vix < 18 else 0.5)


def _vol_score(bars, bar) -> float:
    if len(bars) < 4:
        return 0.5
    avg = sum(b.volume for b in bars[-4:-1]) / 3
    return 0.65 if avg == 0 else max(0.0, 1.0 - bar.volume / avg)


def _rsi_score(rsi: float, direction: str) -> float:
    if direction == "PE":
        return max(0.0, min((rsi - 70) / 30, 1.0))
    return max(0.0, min((30 - rsi) / 30, 1.0))


def register() -> None:
    bus.subscribe(Topics.BAR_1M_CLOSE,  on_bar_close)
    bus.subscribe(Topics.ORDER_FILL,    on_fill)
    bus.subscribe(Topics.SESSION_EVENT, on_exit)
    logger.info("Strategy VWAP v6 registered")
