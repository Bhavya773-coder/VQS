"""
strategy_mean_rev.py — Strategy 5: Bollinger Band mean-reversion.

v5 changes:
  - validate_signal() called (includes delta divergence guard from funnel)
  - MeanRev keeps 1.0× ATR SL (tighter is correct — thesis breaks fast)
  - t1_premium / t2_premium set to 0.0 (risk_engine computes from final SL)
  - on_exit subscribes to trade_exited for correct cool-down
"""
from __future__ import annotations
import logging
from datetime import datetime, time

from core.config import (
    MEAN_REV_EXPIRY_LAST_ENTRY, is_expiry_day,
    MEAN_REV_BB_PERIOD, MEAN_REV_BB_STD, MEAN_REV_MAX_HOLD_BARS,
    THETA_TIME_VALUE_MIN_RATIO, ALL_DAY_TRADING, STRATEGY_WINDOWS,
)
from core.event_bus import bus, Topics, Event
from core.market_state import MarketState, OHLCBar
from core.market_data import get_context
from core.signal import Signal
from core.signal_funnel import validate_signal
from utils.indicators import rsi, bollinger_bands, bb_bandwidth

logger = logging.getLogger(__name__)
state  = MarketState()

_open_scratch: dict[str, dict] = {}
_last_exit_time: dict[tuple, datetime] = {}


async def on_bar_close(event: Event) -> None:
    symbol: str     = event.payload.get("symbol")
    bar:    OHLCBar = event.payload.get("bar")
    now:    datetime = bar.timestamp

    if symbol in _open_scratch:
        _open_scratch[symbol]["bars_held"] += 1
        if _open_scratch[symbol]["bars_held"] >= MEAN_REV_MAX_HOLD_BARS:
            await bus.publish(Topics.SESSION_EVENT,
                              {"action": "force_exit", "strategy": "MEAN_REV", "symbol": symbol},
                              source="MEAN_REV")
            del _open_scratch[symbol]
        return

    if not _is_active(now, symbol):
        return

    inst = state.get(symbol)
    ctx  = get_context(symbol)
    if not ctx.chain_populated:
        return

    closes = [b.close for b in inst.bars_1m]
    if len(closes) < MEAN_REV_BB_PERIOD + 2:
        return

    upper, mid, lower = bollinger_bands(closes, MEAN_REV_BB_PERIOD, MEAN_REV_BB_STD)
    bw  = bb_bandwidth(upper, lower, mid)
    ltp = ctx.ltp

    # Band must be contracting
    if len(closes) >= MEAN_REV_BB_PERIOD + 5:
        pu, _, pl = bollinger_bands(closes[:-3], MEAN_REV_BB_PERIOD, MEAN_REV_BB_STD)
        if bw >= bb_bandwidth(pu, pl, (pu + pl) / 2):
            return

    rsi_now  = rsi(closes[-20:], 14)
    rsi_prev = rsi(closes[-23:-3], 14)

    # Dynamic, bandwidth-aware touch thresholds to prevent premature entry in wide bands
    offset_ratio = max(0.0005, min(0.0025, bw * 0.10))
    touch_upper = ltp >= upper * (1.0 - offset_ratio)
    touch_lower = ltp <= lower * (1.0 + offset_ratio)

    if touch_upper and rsi_now < rsi_prev:
        direction = "PE"
    elif touch_lower and rsi_now > rsi_prev:
        direction = "CE"
    else:
        return

    # Cool-down: don't re-enter after a loss
    last_exit = _last_exit_time.get((symbol, direction))
    if last_exit and (now - last_exit).total_seconds() < 300:
        return

    if abs(ctx.oi_change_pct) > ctx.oi_max_mean_rev and ctx.oi_building:
        return
    if ctx.iv_percentile > ctx.iv_ceil_mean_rev:
        return

    # v5: Signal funnel (includes delta divergence guard for MeanRev)
    if not validate_signal("MEAN_REV", symbol, direction, inst, ctx, state):
        return

    entry_prem, strike, delta, gamma, sec_id = _pick_option(ctx, direction)
    if entry_prem <= 0 or not (0.25 <= delta <= 0.50):
        return

    # Theta filter
    intrinsic = max(0.0, ltp - strike) if direction == "CE" else max(0.0, strike - ltp)
    time_value_ratio = (entry_prem - intrinsic) / entry_prem if entry_prem > 0 else 0.0
    if time_value_ratio < THETA_TIME_VALUE_MIN_RATIO:
        return

    # MeanRev intentionally uses 1.0× ATR (tighter than trend strategies)
    atr     = inst.atr or (entry_prem * 0.30)
    sl_dist = 1.0 * atr

    signal = Signal(
        strategy_id     = "MEAN_REV",
        instrument      = symbol,
        direction       = direction,
        regime_required = ["LOW", "TRENDING"],
        entry_premium   = entry_prem,
        sl_distance_index = sl_dist,
        t1_premium      = 0.0,
        t2_premium      = 0.0,
        strike          = strike,
        delta           = abs(delta),
        security_id     = sec_id,
        score_oi        = max(0.0, 1.0 - abs(ctx.oi_change_pct) / 0.03),
        score_vix       = 1.0 if state.vix < 13 else 0.6,
        score_greeks    = min(delta / 0.45 + gamma * 5, 1.0),
        score_breadth   = (0.78 if ctx.poc_price > 0 and
                           abs(ctx.poc_distance_pct) < 0.002 else 0.60),
        score_volume    = 0.65,
        score_momentum  = min(abs(rsi_now - rsi_prev) / 10, 1.0),
        notes           = (f"MeanRev {direction} ltp={ltp:.2f} "
                           f"bb={lower:.2f}/{upper:.2f} tv={time_value_ratio:.3f}"),
    )
    signal.recompute()
    _open_scratch[symbol] = {"bars_held": 0}

    logger.info("MEAN_REV signal: %s %s conf=%.3f entry=₹%.2f", symbol, direction,
                signal.confidence, entry_prem)
    await bus.publish(Topics.SIGNAL, signal, source="MEAN_REV")


async def on_exit(event: Event) -> None:
    """Record exit for cool-down."""
    payload = event.payload
    if payload.get("action") != "trade_exited":
        return
    symbol    = payload.get("symbol")
    direction = payload.get("direction")
    if symbol and direction:
        _last_exit_time[(symbol, direction)] = datetime.now()
        _open_scratch.pop(symbol, None)


def _is_active(now: datetime, symbol: str) -> bool:
    if state.kill_switch_active:
        return False
    # On expiry day, MEAN_REV stops at MEAN_REV_EXPIRY_LAST_ENTRY (13:30)
    # Gamma flip risk in expiry PM makes mean-reversion unreliable
    if is_expiry_day(symbol, now.date()):
        h, m = MEAN_REV_EXPIRY_LAST_ENTRY.split(":")
        if now.time() >= time(int(h), int(m)):
            return False
    if ALL_DAY_TRADING:
        return True
    t   = now.time()
    win = STRATEGY_WINDOWS.get("MEAN_REV", {"start": "11:00", "end": "14:30"})
    return (datetime.strptime(win["start"], "%H:%M").time()
            <= t <=
            datetime.strptime(win["end"], "%H:%M").time()
            and state.regime != "SPIKE")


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
    bus.subscribe(Topics.SESSION_EVENT, on_exit)
    logger.info("Strategy MEAN_REV v5 registered")
