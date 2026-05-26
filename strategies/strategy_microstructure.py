"""
strategy_microstructure.py — Strategy 6: Cumulative Delta Divergence.

v5 changes:
  - CRITICAL BUG FIX: t1_premium / t2_premium referenced `entry_premium`
    (undefined var) instead of `entry_prem`. Silent NameError in signal init.
  - Uses sl_distance_index for unified SL computation
  - validate_signal() called
  - Microstructure keeps 180s time-stop as primary exit, bar backstop as safety
"""
from __future__ import annotations
import asyncio
import logging
from collections import deque
from datetime import datetime, timedelta
from typing import Deque, Optional

from core.config import (
    CDD_WINDOW_SECONDS, CDD_TIME_STOP_SECONDS,
    CDD_SPREAD_THRESHOLD_TICKS, CDD_OI_STRIKE_CONCENTRATION,
    ALL_DAY_TRADING, STRATEGY_WINDOWS, MAX_HOLD_BARS,
    get_sl_atr_mult, SL_PREMIUM_PCT,
)
from core.event_bus import bus, Topics, Event
from core.market_state import MarketState
from core.market_data import get_context
from core.signal import Signal
from core.signal_funnel import validate_signal

logger = logging.getLogger(__name__)
state  = MarketState()


class CDDTracker:
    def __init__(self) -> None:
        self._ticks: Deque[tuple] = deque()
        self._open_ts:  Optional[datetime] = None
        self._open_dir: Optional[str]      = None

    def add_tick(self, ts: datetime, buy_vol: float, sell_vol: float) -> None:
        self._ticks.append((ts, buy_vol - sell_vol))
        cutoff = ts - timedelta(seconds=CDD_WINDOW_SECONDS)
        while self._ticks and self._ticks[0][0] < cutoff:
            self._ticks.popleft()

    @property
    def cumulative_delta(self) -> float:
        return sum(v for _, v in self._ticks)

    def is_time_stop_hit(self, now: datetime) -> bool:
        if self._open_ts is None:
            return False
        return (now - self._open_ts).seconds >= CDD_TIME_STOP_SECONDS

    def set_open(self, ts: datetime, direction: str) -> None:
        self._open_ts  = ts
        self._open_dir = direction

    def clear_open(self) -> None:
        self._open_ts  = None
        self._open_dir = None


_trackers: dict[str, CDDTracker] = {
    "NIFTY":     CDDTracker(),
    "BANKNIFTY": CDDTracker(),
}
_hold_counters: dict[str, int] = {}
# Per-bar dedup: only evaluate signal logic once per 1-min bar per symbol
_last_eval_bar: dict[str, int] = {"NIFTY": -1, "BANKNIFTY": -1}


async def on_tick(event: Event) -> None:
    symbol   = event.payload.get("symbol")
    ts       = event.payload.get("timestamp", datetime.now())
    buy_vol  = float(event.payload.get("buy_volume",  0))
    sell_vol = float(event.payload.get("sell_volume", 0))

    tracker = _trackers[symbol]
    tracker.add_tick(ts, buy_vol, sell_vol)

    if tracker.is_time_stop_hit(ts):
        logger.info("CDD %s: 180s time-stop", symbol)
        await bus.publish(Topics.SESSION_EVENT,
                          {"action": "force_exit", "strategy": "MICROSTRUCTURE", "symbol": symbol},
                          source="MICROSTRUCTURE")
        tracker.clear_open()
        return

    if not _is_active(ts, symbol):
        return

    # Per-bar dedup: skip if already evaluated this bar (prevents 400+ tick-level log floods)
    import time as _t
    bar_num = int(_t.time() // 60)
    if _last_eval_bar.get(symbol, -1) == bar_num:
        return
    _last_eval_bar[symbol] = bar_num

    inst = state.get(symbol)
    ctx  = get_context(symbol)
    if not ctx.chain_populated:
        return

    # Spread check
    spread_ticks = 0.0
    if inst.bid_book and inst.ask_book:
        spread_ticks = (inst.ask_book[0].price - inst.bid_book[0].price) / 0.05
        if spread_ticks > CDD_SPREAD_THRESHOLD_TICKS:
            return

    cdd   = tracker.cumulative_delta
    price = ctx.ltp

    bars_5m = inst.bars_1m[-5:] if len(inst.bars_1m) >= 5 else []
    if not bars_5m:
        return

    fivemin_low  = min(b.low  for b in bars_5m)
    fivemin_high = max(b.high for b in bars_5m)

    new_low  = price <= fivemin_low  * 1.001
    new_high = price >= fivemin_high * 0.999

    if new_low and cdd > 0:
        direction = "CE"
    elif new_high and cdd < 0:
        direction = "PE"
    else:
        return

    if not _find_major_oi_strike(symbol, price, direction, ctx):
        return

    # v5: Signal funnel
    if not validate_signal("MICROSTRUCTURE", symbol, direction, inst, ctx, state):
        return

    entry_prem, strike, delta, gamma, sec_id = _pick_option(ctx, direction)
    if entry_prem <= 0 or delta < 0.30:
        return

    # Theta filter
    intrinsic = max(0.0, price - strike) if direction == "CE" else max(0.0, strike - price)
    if entry_prem > 0 and (entry_prem - intrinsic) / entry_prem < 0.02:
        return

    # v5: ATR-based SL (regime-aware, consistent with other strategies)
    atr     = inst.atr or (entry_prem * 0.30)
    sl_dist = get_sl_atr_mult(state.regime) * atr

    signal = Signal(
        strategy_id     = "MICROSTRUCTURE",
        instrument      = symbol,
        direction       = direction,
        regime_required = ["LOW", "TRENDING", "SPIKE"],
        entry_premium   = entry_prem,      # v5 fix: was `entry_premium` (NameError)
        sl_distance_index = sl_dist,
        t1_premium      = 0.0,             # v5 fix: was `entry_premium * ...` (NameError)
        t2_premium      = 0.0,
        strike          = strike,
        delta           = abs(delta),
        security_id     = sec_id,
        score_oi        = 0.90,
        score_vix       = 0.80,
        score_greeks    = min(delta / 0.50 + gamma * 6, 1.0),
        score_breadth   = 0.70,
        score_volume    = min(abs(cdd) / 1000, 1.0),
        score_momentum  = 0.75,
        notes           = (f"CDD {direction}: cdd={cdd:.0f} "
                           f"spread={spread_ticks:.1f} delta={delta:.3f}"),
    )
    signal.recompute()

    if signal.confidence < 0.40:
        return

    tracker.set_open(ts, direction)
    logger.info("MICROSTRUCTURE signal: %s %s conf=%.3f cdd=%.0f",
                symbol, direction, signal.confidence, cdd)
    await bus.publish(Topics.SIGNAL, signal, source="MICROSTRUCTURE")


async def on_bar_close(event: Event) -> None:
    """Bar-level backstop for max hold timer."""
    symbol: str = event.payload.get("symbol")
    for tid in list(_hold_counters.keys()):
        pos = state.open_positions.get(tid)
        if pos is None:
            del _hold_counters[tid]
            continue
        sig   = pos["signal"]
        strat = sig.strategy_id if hasattr(sig, "strategy_id") else sig.get("strategy_id", "")
        inst  = sig.instrument  if hasattr(sig, "instrument")  else sig.get("instrument", "")
        if strat == "MICROSTRUCTURE" and inst == symbol:
            _hold_counters[tid] += 1
            if _hold_counters[tid] >= MAX_HOLD_BARS["MICROSTRUCTURE"]:
                await bus.publish(Topics.SESSION_EVENT,
                                  {"action": "force_exit", "strategy": "MICROSTRUCTURE",
                                   "symbol": symbol},
                                  source="MICROSTRUCTURE")
                del _hold_counters[tid]


async def on_fill(event: Event) -> None:
    trade_id = event.payload.get("trade_id")
    sig      = event.payload.get("signal")
    if sig is None:
        return
    strat = sig.strategy_id if hasattr(sig, "strategy_id") else sig.get("strategy_id", "")
    if strat == "MICROSTRUCTURE":
        _hold_counters[trade_id] = 0


def _is_active(ts: datetime, symbol: str) -> bool:
    if state.kill_switch_active:
        return False
    if ALL_DAY_TRADING:
        return True
    t = ts.time()
    win = STRATEGY_WINDOWS.get("MICROSTRUCTURE", {"start": "09:25", "end": "15:00"})
    return (datetime.strptime(win["start"], "%H:%M").time()
            <= t <
            datetime.strptime(win["end"], "%H:%M").time())


def _find_major_oi_strike(symbol: str, price: float, direction: str, ctx) -> bool:
    if not ctx.chain_populated:
        return False
    total_oi = ctx.total_ce_oi if direction == "CE" else ctx.total_pe_oi
    if total_oi == 0:
        return False
    inst  = state.get(symbol)
    chain = inst.option_chain
    for strike, opt in chain.items():
        if abs(strike - price) > 50:
            continue
        s_oi = opt.ce_oi if direction == "CE" else opt.pe_oi
        if s_oi / total_oi >= CDD_OI_STRIKE_CONCENTRATION:
            return True
    return False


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
    bus.subscribe(Topics.TICK,         on_tick)
    bus.subscribe(Topics.BAR_1M_CLOSE, on_bar_close)
    bus.subscribe(Topics.ORDER_FILL,   on_fill)
    logger.info("Strategy MICROSTRUCTURE v5 registered")
