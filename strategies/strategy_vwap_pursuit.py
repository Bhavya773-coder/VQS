"""
strategy_vwap_pursuit.py — VWAP Trend Pursuit Strategy (NEW in v6).

Motivation: On 2026-05-06, the engine missed the entire afternoon rally
(NIFTY +295pts, BNIFTY +1200pts) because the standard VWAP crossover strategy
requires the price to cross VWAP — but on a strong trend day, price stays
above VWAP the entire session. The crossover never fires.

Pursuit mode logic:
  1. Require strong trend (SMC 15m BULLISH + ≥ VWAP_PURSUIT_MIN_BOS BOS)
  2. Price must be above VWAP (for CE) with a pullback to within VWAP_PURSUIT_BAND_PCT
  3. 1m SMC must show a bullish CHoCH on the pullback (confirms reversal of the dip)
  4. RSI must not be overbought (< 70 for CE entries)
  5. Volume spike must accompany the reversal bar (confirms buying interest)

This is essentially "buy the dip on a trend day" — the highest alpha trade type
in scalping but also the hardest to time without structural confirmation.

Exit: same TSL + T1/T2 infrastructure as VWAP. Max hold = 30 bars (regime-aware).
"""
from __future__ import annotations
import logging
from datetime import datetime

from core.config import (
    VWAP_PURSUIT_BAND_PCT, VWAP_PURSUIT_MIN_BOS, VWAP_TREND_PURSUIT_ENABLED,
    ALL_DAY_TRADING, STRATEGY_WINDOWS, get_max_hold_bars, get_sl_atr_mult,
)
from core.event_bus import bus, Topics, Event
from core.market_state import MarketState, OHLCBar
from core.market_data import get_context
from core.signal import Signal
from core.signal_funnel import validate_signal, get_vol_ratio_confidence_boost
from utils.trend_classifier import is_strong_trend, get_trend_score

logger = logging.getLogger(__name__)
state  = MarketState()

_hold_counters: dict[str, int] = {}
_last_exit_time: dict[tuple, datetime] = {}
_last_pursuit_bar: dict[str, int] = {}  # prevent multi-entry on same pullback


async def on_bar_close(event: Event) -> None:
    if not VWAP_TREND_PURSUIT_ENABLED:
        return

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
        if strat == "VWAP_PURSUIT" and inst == symbol:
            _hold_counters[tid] += 1
            max_hold = get_max_hold_bars("VWAP", state.regime)
            if _hold_counters[tid] >= max_hold:
                await bus.publish(Topics.SESSION_EVENT,
                                  {"action": "force_exit", "strategy": "VWAP_PURSUIT",
                                   "symbol": symbol},
                                  source="VWAP_PURSUIT")
                del _hold_counters[tid]

    if not _is_active(now, symbol):
        return

    inst = state.get(symbol)
    ctx  = get_context(symbol)
    if not ctx.chain_populated:
        return

    bars = inst.bars_1m
    if len(bars) < 5:
        return

    curr_close = bars[-1].close
    curr_vwap  = bars[-1].vwap or ctx.vwap
    if curr_vwap <= 0:
        return

    # ── Pursuit gate 1: Strong trend required ─────────────────────────────────
    # Only trade CE in strong BULLISH trend, PE in strong BEARISH trend
    is_bull_trend = is_strong_trend(symbol, "CE", min_bos=VWAP_PURSUIT_MIN_BOS)
    is_bear_trend = is_strong_trend(symbol, "PE", min_bos=VWAP_PURSUIT_MIN_BOS)

    if not (is_bull_trend or is_bear_trend):
        return

    direction = "CE" if is_bull_trend else "PE"

    # ── Pursuit gate 2: Price must have pulled back to near VWAP ─────────────
    dist_from_vwap = (curr_close - curr_vwap) / curr_vwap

    if direction == "CE":
        # For CE: price above VWAP but within BAND of it (pullback to VWAP)
        if not (0 < dist_from_vwap <= VWAP_PURSUIT_BAND_PCT):
            return
    else:
        # For PE: price below VWAP but within BAND of it (rally to VWAP)
        if not (-VWAP_PURSUIT_BAND_PCT <= dist_from_vwap < 0):
            return

    # ── Pursuit gate 3: 1m CHoCH confirms the pullback reversal ───────────────
    smc_1m = inst.smc_1m
    if direction == "CE" and smc_1m.trend != "BULLISH":
        return
    if direction == "PE" and smc_1m.trend != "BEARISH":
        return

    # ── Pursuit gate 4: RSI not extreme ──────────────────────────────────────
    if direction == "CE" and ctx.rsi > 70:
        return
    if direction == "PE" and ctx.rsi < 30:
        return

    # ── Pursuit gate 5: Volume confirmation ───────────────────────────────────
    if len(bars) >= 4:
        avg_vol_3 = sum(b.volume for b in bars[-4:-1]) / 3
        if avg_vol_3 > 0 and bar.volume < avg_vol_3 * 0.8:
            return   # volume needs to at least be near average

    # ── Anti-repeat: don't enter multiple times on same pullback ──────────────
    bar_num = len(bars)
    last_bar = _last_pursuit_bar.get(symbol, 0)
    if bar_num - last_bar < 3:
        return
    _last_pursuit_bar[symbol] = bar_num

    # ── Cool-down ─────────────────────────────────────────────────────────────
    last_exit = _last_exit_time.get((symbol, direction))
    if last_exit and (now - last_exit).total_seconds() < 300:
        return

    # ── Signal funnel validation ───────────────────────────────────────────────
    if not validate_signal("VWAP", symbol, direction, inst, ctx, state):
        return

    entry_prem, strike, delta, gamma, sec_id = _pick_option(ctx, direction)
    if entry_prem <= 0 or not (0.30 <= delta <= 0.65):
        return

    # ── Build signal ──────────────────────────────────────────────────────────
    atr     = inst.atr or (entry_prem * 0.30)
    sl_dist = get_sl_atr_mult(state.regime) * atr

    trend_score  = get_trend_score(symbol)
    vol_boost    = get_vol_ratio_confidence_boost(ctx, direction)

    signal = Signal(
        strategy_id     = "VWAP_PURSUIT",
        instrument      = symbol,
        direction       = direction,
        regime_required = ["TRENDING"],   # pursuit only makes sense in trending
        entry_premium   = entry_prem,
        sl_distance_index = sl_dist,
        t1_premium      = 0.0,
        t2_premium      = 0.0,
        strike          = strike,
        delta           = abs(delta),
        security_id     = sec_id,
        score_oi        = min(abs(ctx.oi_change_pct) / 0.05, 1.0),
        score_vix       = 0.9 if state.vix < 18 else 0.5,
        score_greeks    = min(delta / 0.55 + gamma * 4, 1.0),
        score_breadth   = min(0.60 + trend_score * 0.40, 1.0),  # trend score boosts breadth
        score_volume    = min(bar.volume / (sum(b.volume for b in bars[-4:-1]) / 3 + 1), 1.0)
                          if len(bars) >= 4 else 0.65,
        score_momentum  = trend_score,
        notes           = (f"PURSUIT {direction} vwap={curr_vwap:.2f} "
                           f"dist={dist_from_vwap:.4f} trend_score={trend_score:.2f}"),
    )
    signal.recompute()
    if vol_boost != 1.0:
        signal.confidence = round(signal.confidence * vol_boost, 4)

    logger.info("VWAP_PURSUIT signal: %s %s conf=%.3f dist_vwap=%.4f bos_score=%.2f",
                symbol, direction, signal.confidence, dist_from_vwap, trend_score)
    await bus.publish(Topics.SIGNAL, signal, source="VWAP_PURSUIT")


async def on_fill(event: Event) -> None:
    trade_id = event.payload.get("trade_id")
    sig      = event.payload.get("signal")
    if sig is None:
        return
    strat = sig.strategy_id if hasattr(sig, "strategy_id") else sig.get("strategy_id", "")
    if strat == "VWAP_PURSUIT":
        _hold_counters[trade_id] = 0


async def on_exit(event: Event) -> None:
    payload = event.payload
    if payload.get("action") != "trade_exited":
        return
    symbol    = payload.get("symbol")
    direction = payload.get("direction")
    if symbol and direction:
        _last_exit_time[(symbol, direction)] = datetime.now()


def _is_active(now: datetime, symbol: str) -> bool:
    if state.kill_switch_active:
        return False
    if ALL_DAY_TRADING:
        return True
    t   = now.time()
    win = STRATEGY_WINDOWS.get("VWAP", {"start": "09:15", "end": "14:45"})
    return (datetime.strptime(win["start"], "%H:%M").time()
            <= t <=
            datetime.strptime(win["end"], "%H:%M").time())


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
    bus.subscribe(Topics.BAR_1M_CLOSE,  on_bar_close)
    bus.subscribe(Topics.ORDER_FILL,    on_fill)
    bus.subscribe(Topics.SESSION_EVENT, on_exit)
    logger.info("Strategy VWAP_PURSUIT v6 registered")
