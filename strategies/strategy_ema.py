"""
strategy_ema.py — Strategy 4: Institutional EMA crossover.

v5 changes:
  - get_sl_atr_mult(regime) for regime-aware SL
  - validate_signal() called
  - on_exit subscribes to SESSION_EVENT and reads trade_exited correctly
  - vol_ratio confidence boost applied
"""
from __future__ import annotations
import logging
from datetime import datetime

from core.config import (
    EMA_FAST, EMA_SLOW, EMA_VOLUME_MULT, EMA_OI_CHANGE_PCT,
    ALL_DAY_TRADING, STRATEGY_WINDOWS, MAX_HOLD_BARS,
    get_sl_atr_mult,
)
from core.event_bus import bus, Topics, Event
from core.market_state import MarketState, OHLCBar
from core.market_data import get_context
from core.signal import Signal
from core.signal_funnel import validate_signal, get_vol_ratio_confidence_boost
from utils.indicators import ema

logger = logging.getLogger(__name__)
state  = MarketState()

_prev_fast: dict[str, float] = {"NIFTY": 0.0, "BANKNIFTY": 0.0}
_prev_slow: dict[str, float] = {"NIFTY": 0.0, "BANKNIFTY": 0.0}
_last_trigger_time: dict[str, dict[str, datetime]] = {
    "NIFTY":     {"CE": datetime.min, "PE": datetime.min},
    "BANKNIFTY": {"CE": datetime.min, "PE": datetime.min},
}
_hold_counters: dict[str, int] = {}


async def on_bar_close(event: Event) -> None:
    symbol: str     = event.payload.get("symbol")
    bar:    OHLCBar = event.payload.get("bar")
    now:    datetime = bar.timestamp

    for tid in list(_hold_counters.keys()):
        pos = state.open_positions.get(tid)
        if pos is None:
            del _hold_counters[tid]
            continue
        sig   = pos["signal"]
        strat = sig.strategy_id if hasattr(sig, "strategy_id") else sig.get("strategy_id", "")
        inst  = sig.instrument  if hasattr(sig, "instrument")  else sig.get("instrument", "")
        if strat == "EMA" and inst == symbol:
            _hold_counters[tid] += 1
            if _hold_counters[tid] >= MAX_HOLD_BARS["EMA"]:
                await bus.publish(Topics.SESSION_EVENT,
                                  {"action": "force_exit", "strategy": "EMA", "symbol": symbol},
                                  source="EMA")
                del _hold_counters[tid]

    if not _is_active(now, symbol):
        return

    inst   = state.get(symbol)
    ctx    = get_context(symbol)
    if not ctx.chain_populated:
        return

    closes = [b.close for b in inst.bars_1m]
    if len(closes) < EMA_SLOW + 2:
        return

    curr_fast = ema(closes, EMA_FAST)
    curr_slow = ema(closes, EMA_SLOW)
    prev_fast = _prev_fast[symbol]
    prev_slow = _prev_slow[symbol]
    _prev_fast[symbol] = curr_fast
    _prev_slow[symbol] = curr_slow

    if prev_fast == 0 or prev_slow == 0:
        return

    crossed_up   = prev_fast <= prev_slow and curr_fast > curr_slow
    crossed_down = prev_fast >= prev_slow and curr_fast < curr_slow
    if not (crossed_up or crossed_down):
        return

    direction = "CE" if crossed_up else "PE"

    # VWAP side filter
    if direction == "CE" and ctx.ltp < ctx.vwap:
        return
    if direction == "PE" and ctx.ltp > ctx.vwap:
        return

    bars = inst.bars_1m
    if len(bars) < 21:
        return
    avg_vol_20 = sum(b.volume for b in bars[-21:-1]) / 20
    if avg_vol_20 > 0 and bar.volume < avg_vol_20 * EMA_VOLUME_MULT:
        return

    if state.vix > 30:
        return
    if abs(ctx.oi_change_pct) < ctx.oi_min_ema:
        return

    # 30-min cooldown per direction
    last_trigger = _last_trigger_time[symbol].get(direction, datetime.min)
    if (now - last_trigger).total_seconds() < 1800:
        return
    _last_trigger_time[symbol][direction] = now

    # v5: Signal funnel
    if not validate_signal("EMA", symbol, direction, inst, ctx, state):
        return

    entry_prem, strike, delta, gamma, sec_id = _pick_option(ctx, direction)
    if entry_prem <= 0 or delta < 0.35:
        return

    atr     = inst.atr or (entry_prem * 0.30)
    sl_dist = get_sl_atr_mult(state.regime) * atr

    smc_penalty = 1.0
    if direction == "CE" and ctx.smc_trend == "BEARISH":
        smc_penalty = 0.50
    elif direction == "PE" and ctx.smc_trend == "BULLISH":
        smc_penalty = 0.50

    signal = Signal(
        strategy_id     = "EMA",
        instrument      = symbol,
        direction       = direction,
        regime_required = ["TRENDING"],
        entry_premium   = entry_prem,
        sl_distance_index = sl_dist,
        t1_premium      = 0.0,
        t2_premium      = 0.0,
        strike          = strike,
        delta           = abs(delta),
        security_id     = sec_id,
        score_oi        = min(abs(ctx.oi_change_pct) / 0.10, 1.0),
        score_vix       = 1.0 if 13 <= state.vix <= 18 else 0.5,
        score_greeks    = min(delta / 0.55 + gamma * 4, 1.0),
        score_breadth   = 0.72,
        score_volume    = min(bar.volume / (avg_vol_20 * EMA_VOLUME_MULT + 1), 1.0)
                          if avg_vol_20 > 0 else 0.65,
        score_momentum  = min(abs(curr_fast - curr_slow) / (curr_slow * 0.003), 1.0),
        notes           = (f"EMA {direction} fast={curr_fast:.2f} slow={curr_slow:.2f} "
                           f"delta={delta:.3f}"),
    )
    signal.recompute()
    if smc_penalty < 1.0:
        signal.confidence = round(signal.confidence * smc_penalty, 4)

    vol_boost = get_vol_ratio_confidence_boost(ctx, direction)
    if vol_boost != 1.0:
        signal.confidence = round(signal.confidence * vol_boost, 4)

    logger.info("EMA signal: %s %s conf=%.3f entry=₹%.2f", symbol, direction,
                signal.confidence, entry_prem)
    await bus.publish(Topics.SIGNAL, signal, source="EMA")


async def on_fill(event: Event) -> None:
    trade_id = event.payload.get("trade_id")
    sig      = event.payload.get("signal")
    if sig is None:
        return
    strat = sig.strategy_id if hasattr(sig, "strategy_id") else sig.get("strategy_id", "")
    if strat == "EMA":
        _hold_counters[trade_id] = 0


def _is_active(now: datetime, symbol: str) -> bool:
    if state.kill_switch_active:
        return False
    if ALL_DAY_TRADING:
        return True
    t   = now.time()
    win = STRATEGY_WINDOWS.get("EMA", {"start": "09:15", "end": "14:45"})
    return (datetime.strptime(win["start"], "%H:%M").time()
            <= t <=
            datetime.strptime(win["end"], "%H:%M").time()
            and state.regime in ("TRENDING", "SPIKE"))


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


def register() -> None:
    bus.subscribe(Topics.BAR_1M_CLOSE, on_bar_close)
    bus.subscribe(Topics.ORDER_FILL,   on_fill)
    logger.info("Strategy EMA v5 registered")
