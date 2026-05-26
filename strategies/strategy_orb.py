"""
strategy_orb.py — Strategy 1: Opening Range Breakout.

v5 changes:
  - SL uses get_sl_atr_mult(regime) — regime-aware ATR multiplier
  - ce_pe_vol_ratio directional boost via signal_funnel.get_vol_ratio_confidence_boost()
  - signal_funnel.validate_signal() called before Signal construction
  - on_exit handler correctly reads symbol+direction from SESSION_EVENT
"""
from __future__ import annotations
import logging
from datetime import datetime, time

from core.config import (
    ORB_WINDOW_MINUTES_EXPIRY, is_expiry_day,
    ORB_WINDOW_MINUTES, ORB_BREAKOUT_BUFFER_PCT, ORB_VOLUME_MULT,
    SESSION, ALL_DAY_TRADING, STRATEGY_WINDOWS, MAX_HOLD_BARS,
    get_sl_atr_mult,
)
from core.event_bus import bus, Topics, Event
from core.market_state import MarketState, OHLCBar
from core.market_data import get_context
from core.signal import Signal
from core.signal_funnel import validate_signal, get_vol_ratio_confidence_boost

logger = logging.getLogger(__name__)
state  = MarketState()

_orb_high:  dict[str, float] = {"NIFTY": 0.0, "BANKNIFTY": 0.0}
_orb_low:   dict[str, float] = {"NIFTY": 0.0, "BANKNIFTY": 0.0}
_orb_set:   dict[str, bool]  = {"NIFTY": False, "BANKNIFTY": False}
_triggered: dict[str, bool]  = {"NIFTY": False, "BANKNIFTY": False}
_hold_counters: dict[str, int] = {}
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
        if strat == "ORB" and inst == symbol:
            _hold_counters[tid] += 1
            if _hold_counters[tid] >= MAX_HOLD_BARS["ORB"]:
                await bus.publish(Topics.SESSION_EVENT,
                                  {"action": "force_exit", "strategy": "ORB", "symbol": symbol},
                                  source="ORB")
                del _hold_counters[tid]

    if not _is_active(now, symbol):
        return

    inst = state.get(symbol)
    ctx  = get_context(symbol)
    if not ctx.chain_populated:
        return

    # Phase 1: build opening range (9:15–9:30)
    orb_end = now.replace(hour=9, minute=int(SESSION["orb_end"].split(":")[1]),
                          second=0, microsecond=0)
    # On expiry day: tighter 15-min ORB window prevents false breakout levels
    orb_minutes = (ORB_WINDOW_MINUTES_EXPIRY
                   if is_expiry_day(symbol, now.date())
                   else ORB_WINDOW_MINUTES)
    if now <= orb_end:
        bars = inst.bars_1m[-orb_minutes:]
        if bars:
            _orb_high[symbol] = max(b.high for b in bars)
            _orb_low[symbol]  = min(b.low  for b in bars)
        return

    if not _orb_set[symbol]:
        _orb_set[symbol] = True
        if _orb_high[symbol] == 0.0 and len(inst.bars_1m) >= 5:
            pseudo = inst.bars_1m[:5]
            _orb_high[symbol] = max(b.high for b in pseudo)
            _orb_low[symbol]  = min(b.low  for b in pseudo)
        logger.info("ORB set %s: H=%.2f L=%.2f", symbol, _orb_high[symbol], _orb_low[symbol])

    if _triggered[symbol]:
        return

    orb_h = _orb_high[symbol]
    orb_l = _orb_low[symbol]
    ltp   = ctx.ltp
    buf   = orb_h * ORB_BREAKOUT_BUFFER_PCT if orb_h > 0 else 5.0

    recent_vols = [b.volume for b in inst.bars_1m[-6:-1]] if len(inst.bars_1m) >= 6 else []
    avg_vol  = sum(recent_vols) / len(recent_vols) if recent_vols else 0
    all_zero = avg_vol == 0 and bar.volume == 0
    vol_ok   = all_zero or (avg_vol > 0 and bar.volume >= avg_vol * ORB_VOLUME_MULT)

    oi_chg = ctx.oi_change_pct

    smc_penalty = 1.0
    if ltp > orb_h + buf and vol_ok and oi_chg >= ctx.oi_min_orb:
        if ctx.smc_trend == "BEARISH":
            smc_penalty = 0.50
        direction = "CE"
    elif ltp < orb_l - buf and vol_ok and oi_chg >= ctx.oi_min_orb:
        if ctx.smc_trend == "BULLISH":
            smc_penalty = 0.50
        direction = "PE"
    else:
        return

    # Cool-down: don't re-enter same direction within 5 min of a loss
    last_exit = _last_exit_time.get((symbol, direction))
    if last_exit and (now - last_exit).total_seconds() < 300:
        return

    # v5: Signal funnel validation (OR-2 gate, OBI, cross-index, ATR)
    if not validate_signal("ORB", symbol, direction, inst, ctx, state):
        return

    entry_prem, strike, delta, gamma, sec_id = _pick_option(ctx, direction)
    if entry_prem <= 0 or delta < 0.35:
        return
    if ctx.iv_percentile > ctx.iv_ceil_orb:
        return

    # v5: Regime-aware ATR SL
    atr     = inst.atr or (entry_prem * 0.30)
    sl_mult = get_sl_atr_mult(state.regime)
    sl_dist = sl_mult * atr

    signal = Signal(
        strategy_id     = "ORB",
        instrument      = symbol,
        direction       = direction,
        regime_required = ["LOW", "TRENDING", "SPIKE"],
        entry_premium   = entry_prem,
        sl_distance_index = sl_dist,
        t1_premium      = 0.0,   # set by risk_engine from final sl
        t2_premium      = 0.0,
        strike          = strike,
        delta           = abs(delta),
        security_id     = sec_id,
        score_oi        = min(oi_chg / 0.05, 1.0),
        score_vix       = _vix_score(),
        score_greeks    = min(delta / 0.55 + gamma * 4, 1.0),
        score_breadth   = 0.75,
        score_volume    = min(bar.volume / (avg_vol + 1), 1.0) if avg_vol > 0 else 0.65,
        score_momentum  = min(abs(ltp - (orb_h if direction == "CE" else orb_l)) / (buf + 1e-9), 1.0),
        notes           = f"ORB {direction} ltp={ltp:.2f} orb_h={orb_h:.2f} orb_l={orb_l:.2f}",
    )
    signal.recompute()
    if smc_penalty < 1.0:
        signal.confidence = round(signal.confidence * smc_penalty, 4)

    # v5: Vol ratio boost
    vol_boost = get_vol_ratio_confidence_boost(ctx, direction)
    if vol_boost != 1.0:
        signal.confidence = round(signal.confidence * vol_boost, 4)
        signal.notes += f" | vol_ratio_boost={vol_boost:.2f}"

    _triggered[symbol] = True
    logger.info("ORB signal: %s %s conf=%.3f entry=₹%.2f sl_dist=%.2f",
                symbol, direction, signal.confidence, entry_prem, sl_dist)
    await bus.publish(Topics.SIGNAL, signal, source="ORB")


async def on_fill(event: Event) -> None:
    trade_id = event.payload.get("trade_id")
    sig      = event.payload.get("signal")
    if sig is None:
        return
    strat = sig.strategy_id if hasattr(sig, "strategy_id") else sig.get("strategy_id", "")
    if strat == "ORB":
        _hold_counters[trade_id] = 0


async def on_session_window(event: Event) -> None:
    """Reset ORB flags at session start (FREEZE window = 09:15) each day."""
    window = event.payload.get("window", "")
    if window == "FREEZE":
        for sym in list(_triggered.keys()):
            _triggered[sym] = False
            _orb_set[sym]   = False
            _orb_high[sym]  = 0.0
            _orb_low[sym]   = 0.0
        _hold_counters.clear()
        logger.info("ORB: session reset — triggered/orb_set cleared for new day")


async def on_exit(event: Event) -> None:
    """v5: Correctly reads symbol+direction from risk_engine's trade_exited event."""
    payload   = event.payload
    if payload.get("action") != "trade_exited":
        return
    symbol    = payload.get("symbol")
    direction = payload.get("direction")
    if symbol and direction:
        _last_exit_time[(symbol, direction)] = datetime.now()
        logger.debug("ORB cool-down set: %s %s", symbol, direction)


def _is_active(now: datetime, symbol: str) -> bool:
    if state.kill_switch_active:
        return False
    if ALL_DAY_TRADING:
        return True
    t   = now.time()
    win = STRATEGY_WINDOWS.get("ORB", {"start": "09:15", "end": "10:30"})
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


def _vix_score() -> float:
    vix = state.vix
    return 0.9 if vix < 13 else (1.0 if vix < 18 else 0.5)


def register() -> None:
    bus.subscribe(Topics.BAR_1M_CLOSE,  on_bar_close)
    bus.subscribe(Topics.ORDER_FILL,    on_fill)
    bus.subscribe(Topics.SESSION_EVENT, on_exit)
    bus.subscribe(Topics.SESSION_EVENT, on_session_window)
    logger.info("Strategy ORB v6 registered")
