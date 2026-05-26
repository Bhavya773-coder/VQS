"""
strategy_squeeze.py — Strategy 3: Short Covering Squeeze.

v5 changes:
  - CRITICAL BUG FIX: entry_premium variable name was used before assignment
    (signal constructor referenced `entry_premium` instead of `entry_prem`)
  - validate_signal() called
  - Uses sl_distance_index (ATR-based) for unified SL computation in risk_engine
    (was SL_PREMIUM_PCT directly — now consistent with other strategies)
  - t1/t2 set to 0.0 (risk_engine computes from final SL)
"""
from __future__ import annotations
import logging
from datetime import datetime
from collections import deque
from typing import Deque

from core.config import (
    SQUEEZE_OI_DROP_PCT, SQUEEZE_PRICE_RISE_PCT,
    ALL_DAY_TRADING, STRATEGY_WINDOWS, MAX_HOLD_BARS,
    get_sl_atr_mult,
)
from core.event_bus import bus, Topics, Event
from core.market_state import MarketState, OHLCBar
from core.market_data import get_context
from core.signal import Signal
from core.signal_funnel import validate_signal
from utils.indicators import pivot_high

logger = logging.getLogger(__name__)
state  = MarketState()

_oi_history:   dict[str, Deque] = {
    "NIFTY":     deque(maxlen=6),
    "BANKNIFTY": deque(maxlen=6),
}
_last_trigger: dict[tuple, datetime] = {}  # key=(symbol, direction) for per-direction cooldown
_hold_counters: dict[str, int] = {}


async def on_oi_snapshot(event: Event) -> None:
    symbol = event.payload.get("symbol")
    oi     = event.payload.get("oi", 0)
    ts     = event.payload.get("timestamp", datetime.now())
    _oi_history[symbol].append((ts, oi))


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
        if strat == "SQUEEZE" and inst == symbol:
            _hold_counters[tid] += 1
            if _hold_counters[tid] >= MAX_HOLD_BARS["SQUEEZE"]:
                await bus.publish(Topics.SESSION_EVENT,
                                  {"action": "force_exit", "strategy": "SQUEEZE", "symbol": symbol},
                                  source="SQUEEZE")
                del _hold_counters[tid]

    if not _is_active(now, symbol):
        return

    inst = state.get(symbol)
    ctx  = get_context(symbol)
    if not ctx.chain_populated:
        return

    oi_hist = list(_oi_history[symbol])
    if len(oi_hist) < 3:
        return

    oi_start  = oi_hist[0][1]
    oi_latest = oi_hist[-1][1]
    oi_drop   = (oi_start - oi_latest) / (oi_start + 1) if oi_start > 0 else 0

    bars_30m       = inst.bars_1m[-30:] if len(inst.bars_1m) >= 30 else inst.bars_1m
    resistance     = pivot_high(bars_30m, lookback=5)
    price_rise_pct = (ctx.ltp - bars_30m[0].close) / (bars_30m[0].close + 1e-9) if bars_30m else 0

    if not (
        oi_drop >= SQUEEZE_OI_DROP_PCT
        and price_rise_pct >= SQUEEZE_PRICE_RISE_PCT
        and (resistance is None or ctx.ltp > resistance)
    ):
        return

    if len(oi_hist) >= 4:
        prev_drop = (oi_hist[-3][1] - oi_hist[-2][1]) / (oi_hist[-3][1] + 1)
        curr_drop = (oi_hist[-2][1] - oi_hist[-1][1]) / (oi_hist[-2][1] + 1)
        if curr_drop <= prev_drop:
            return

    # Option selection
    direction = "CE"
    if ctx.is_expiry_pm and ctx.otm_ce_ltp > 0:
        entry_prem = ctx.otm_ce_ltp
        strike     = ctx.otm_ce_strike
        delta      = ctx.otm_ce_delta
        gamma      = ctx.otm_ce_gamma
        sec_id     = ctx.otm_ce_security_id
    else:
        entry_prem = ctx.best_ce_ltp
        strike     = ctx.best_ce_strike
        delta      = ctx.best_ce_delta
        gamma      = ctx.best_ce_gamma
        sec_id     = ctx.best_ce_security_id

    if entry_prem <= 0 or not (0.35 <= delta <= 0.65) or gamma < 0.03:
        return

    last = _last_trigger.get((symbol, direction))
    if last and (now - last).seconds < 1800:
        return
    _last_trigger[(symbol, direction)] = now

    # v5: Signal funnel
    if not validate_signal("SQUEEZE", symbol, direction, inst, ctx, state):
        return

    # v5: ATR-based SL (consistent with other strategies)
    atr     = inst.atr or (entry_prem * 0.30)
    sl_dist = get_sl_atr_mult(state.regime) * atr

    vol_score = _vol_score(inst, bar)

    signal = Signal(
        strategy_id     = "SQUEEZE",
        instrument      = symbol,
        direction       = direction,
        regime_required = ["TRENDING", "SPIKE"],
        entry_premium   = entry_prem,         # v5 fix: was `entry_premium` (NameError)
        sl_distance_index = sl_dist,
        t1_premium      = 0.0,
        t2_premium      = 0.0,
        strike          = strike,
        delta           = abs(delta),
        security_id     = sec_id,
        score_oi        = min(oi_drop / SQUEEZE_OI_DROP_PCT, 1.0),
        score_vix       = 1.0 if state.vix > 16 else 0.7,
        score_greeks    = min(delta / 0.55 + gamma * 8, 1.0),
        score_breadth   = 0.68,
        score_volume    = vol_score,
        score_momentum  = min(price_rise_pct / SQUEEZE_PRICE_RISE_PCT, 1.0),
        notes           = (f"Squeeze oi_drop={oi_drop:.3f} "
                           f"price_rise={price_rise_pct:.4f} delta={delta:.3f}"),
    )
    signal.recompute()
    logger.info("SQUEEZE signal: %s CE conf=%.3f entry=₹%.2f", symbol,
                signal.confidence, entry_prem)
    await bus.publish(Topics.SIGNAL, signal, source="SQUEEZE")


async def on_fill(event: Event) -> None:
    trade_id = event.payload.get("trade_id")
    sig      = event.payload.get("signal")
    if sig is None:
        return
    strat = sig.strategy_id if hasattr(sig, "strategy_id") else sig.get("strategy_id", "")
    if strat == "SQUEEZE":
        _hold_counters[trade_id] = 0


def _is_active(now: datetime, symbol: str) -> bool:
    if state.kill_switch_active:
        return False
    if ALL_DAY_TRADING:
        return True
    t = now.time()
    win = STRATEGY_WINDOWS.get("SQUEEZE", {"start": "09:25", "end": "15:00"})
    return (datetime.strptime(win["start"], "%H:%M").time()
            <= t <
            datetime.strptime(win["end"], "%H:%M").time()
            and state.regime in ("TRENDING", "SPIKE"))


def _vol_score(inst, bar) -> float:
    bars = inst.bars_1m
    if len(bars) < 4:
        return 0.6
    avg = sum(b.volume for b in bars[-4:-1]) / 3
    return 0.65 if avg == 0 else min(bar.volume / (avg + 1), 1.0)


def register() -> None:
    bus.subscribe(Topics.BAR_1M_CLOSE, on_bar_close)
    bus.subscribe(Topics.OI_SNAPSHOT,  on_oi_snapshot)
    bus.subscribe(Topics.ORDER_FILL,   on_fill)
    logger.info("Strategy SQUEEZE v5 registered")
