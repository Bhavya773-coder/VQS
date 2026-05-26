"""
strategy_gamma_squeeze.py — Strategy 8: Afternoon Expiry Gamma Squeeze.

Designed for weekly index expiries:
- NIFTY weekly expiry on Tuesday
- BANKNIFTY weekly/monthly expiry on Thursday
- Active strictly between 13:30 and 15:10.
- Evaluates Bollinger Band Width (BBW) compression to detect tightly coiled consolidation (BBW <= 0.0016).
- Fires breakout catalyst on Upper BB crossover (CE) or Lower BB crossover (PE).
- Enforces breakout volume catalyst (volume >= 2.0x of the 10-bar average).
- Pulls OTM options from real-time Dhan chain with delta between 0.20 and 0.35.
"""
from __future__ import annotations
import logging
from datetime import datetime, time
from typing import Optional

from core.config import (
    ALL_DAY_TRADING, STRATEGY_WINDOWS, MAX_HOLD_BARS,
    is_expiry_day,
)
from core.event_bus import bus, Topics, Event
from core.market_state import MarketState, OHLCBar
from core.market_data import get_context
from core.signal import Signal
from core.signal_funnel import validate_signal

logger = logging.getLogger(__name__)
state  = MarketState()

_last_trigger: dict[tuple, datetime] = {}  # key=(symbol, direction) for per-direction cooldown
_hold_counters: dict[str, int] = {}

# BBW Settings
BB_PERIOD = 20
BB_STD    = 2.0
BBW_COMPRESSION_LIMIT = 0.0016  # 16 bps consolidation range


async def on_bar_close(event: Event) -> None:
    symbol: str     = event.payload.get("symbol")
    bar:    OHLCBar = event.payload.get("bar")
    now:    datetime = bar.timestamp

    # 1. Hold Counter management for open positions
    for tid in list(_hold_counters.keys()):
        pos = state.open_positions.get(tid)
        if pos is None:
            del _hold_counters[tid]
            continue
        sig   = pos["signal"]
        strat = sig.strategy_id if hasattr(sig, "strategy_id") else sig.get("strategy_id", "")
        inst  = sig.instrument  if hasattr(sig, "instrument")  else sig.get("instrument", "")
        if strat == "GAMMA_SQUEEZE" and inst == symbol:
            _hold_counters[tid] += 1
            max_hold = MAX_HOLD_BARS.get("GAMMA_SQUEEZE", 10)
            if _hold_counters[tid] >= max_hold:
                await bus.publish(
                    Topics.SESSION_EVENT,
                    {"action": "force_exit", "strategy": "GAMMA_SQUEEZE", "symbol": symbol},
                    source="GAMMA_SQUEEZE",
                )
                del _hold_counters[tid]

    # 2. Timing and Active Gate check
    if not _is_active(now, symbol):
        return

    inst = state.get(symbol)
    ctx  = get_context(symbol)
    if not ctx.chain_populated:
        return

    bars_1m = inst.bars_1m
    if len(bars_1m) < max(BB_PERIOD, 10):
        return

    # 3. Bollinger Band Width Squeeze calculation
    closes = [b.close for b in bars_1m[-BB_PERIOD:]]
    sma = sum(closes) / BB_PERIOD
    variance = sum((c - sma) ** 2 for c in closes) / BB_PERIOD
    std = variance ** 0.5
    upper_band = sma + BB_STD * std
    lower_band = sma - BB_STD * std
    bbw = (upper_band - lower_band) / (sma + 1e-9)

    # 4. Breakout Direction Check
    curr_close = bar.close
    prev_close = bars_1m[-2].close if len(bars_1m) >= 2 else curr_close

    direction = None
    if curr_close > upper_band and prev_close <= upper_band:
        direction = "CE"
    elif curr_close < lower_band and prev_close >= lower_band:
        direction = "PE"

    if not direction:
        return

    # BBW Squeeze Gating
    if bbw > BBW_COMPRESSION_LIMIT:
        logger.debug("GAMMA_SQUEEZE: Setup blocked on %s — bbw %.5f > limit %.5f", symbol, bbw, BBW_COMPRESSION_LIMIT)
        return

    # Breakout Volume Catalyst Gating (>= 2x of last 10 bars average volume)
    recent_volumes = [b.volume for b in bars_1m[-11:-1]]
    avg_vol = sum(recent_volumes) / 10.0
    if avg_vol <= 0 or bar.volume < 2.0 * avg_vol:
        logger.debug("GAMMA_SQUEEZE: Setup blocked on %s — volume spike insufficient (%.1fx vs min 2.0x)", 
                     symbol, bar.volume / (avg_vol + 1e-9))
        return

    # Cooldown check: 15 minutes (900 seconds) between same direction trades
    last = _last_trigger.get((symbol, direction))
    if last and (now - last).total_seconds() < 900:
        return

    # 5. Strike Picker (Retrieve Cheap OTM High-Gamma Option)
    if direction == "CE":
        entry_prem = ctx.otm_ce_ltp
        strike     = ctx.otm_ce_strike
        delta      = ctx.otm_ce_delta
        gamma      = ctx.otm_ce_gamma
        sec_id     = ctx.otm_ce_security_id
    else:
        entry_prem = ctx.otm_pe_ltp
        strike     = ctx.otm_pe_strike
        delta      = ctx.otm_pe_delta
        gamma      = ctx.otm_pe_gamma
        sec_id     = ctx.otm_pe_security_id

    # Validate Option Premium & Delta Range
    if entry_prem <= 0 or not (0.20 <= abs(delta) <= 0.35) or gamma <= 0:
        logger.debug("GAMMA_SQUEEZE: Blocked %s %s strike %s — premium ₹%.2f or delta %.3f out of OTM limits",
                     symbol, direction, strike, entry_prem, abs(delta))
        return

    # Enforce premium boundaries for afternoon expiries (typically ₹5 to ₹30)
    if not (5.0 <= entry_prem <= 30.0):
        logger.debug("GAMMA_SQUEEZE: Blocked %s %s strike %s — premium ₹%.2f outside pricing limits (₹5-₹30)",
                     symbol, direction, strike, entry_prem)
        return

    # 6. Global Signal Funnel Quality Verification
    if not validate_signal("GAMMA_SQUEEZE", symbol, direction, inst, ctx, state):
        return

    _last_trigger[(symbol, direction)] = now

    # Confidence calculation mirroring backtest
    vix_score   = 1.0 if state.vix > 15 else 0.7
    greek_score = min((abs(delta) / 0.25) * 0.5 + gamma * 15, 1.0)
    vol_score   = min(bar.volume / (avg_vol * 3.0), 1.0)
    bbw_score   = max(0.0, min((BBW_COMPRESSION_LIMIT - bbw) / BBW_COMPRESSION_LIMIT, 1.0))
    confidence  = (0.40 * greek_score + 0.20 * bbw_score + 0.20 * vol_score + 0.20 * vix_score)

    # 7. Construct and Dispatch Signal to Risk Engine
    # Target 1, Target 2, and Stop Loss are computed explicitly in risk_engine.py
    signal = Signal(
        strategy_id       = "GAMMA_SQUEEZE",
        instrument        = symbol,
        direction         = direction,
        regime_required   = ["LOW", "TRENDING", "SPIKE"],
        entry_premium     = entry_prem,
        sl_distance_index = entry_prem * 0.40,  # Tight 40% initial SL distance
        t1_premium        = 0.0,
        t2_premium        = 0.0,
        strike            = strike,
        delta             = abs(delta),
        security_id       = sec_id,
        score_oi          = 0.70,   # neutral filler
        score_vix         = vix_score,
        score_greeks      = greek_score,
        score_breadth     = 0.70,
        score_volume      = vol_score,
        score_momentum    = bbw_score,
        notes             = f"GAMMA_SQUEEZE bbw={bbw:.5f} vol_spike={bar.volume/avg_vol:.2f}x",
    )
    signal.recompute()
    signal.confidence = round(confidence, 4)

    logger.info("GAMMA_SQUEEZE signal: %s %s conf=%.3f entry=₹%.2f strike=%s", 
                symbol, direction, signal.confidence, entry_prem, strike)
    await bus.publish(Topics.SIGNAL, signal, source="GAMMA_SQUEEZE")


async def on_fill(event: Event) -> None:
    trade_id = event.payload.get("trade_id")
    sig      = event.payload.get("signal")
    if sig is None:
        return
    strat = sig.strategy_id if hasattr(sig, "strategy_id") else sig.get("strategy_id", "")
    if strat == "GAMMA_SQUEEZE":
        _hold_counters[trade_id] = 0


def _is_active(now: datetime, symbol: str) -> bool:
    if state.kill_switch_active:
        return False
    if not is_expiry_day(symbol, now.date()):
        return False
    if ALL_DAY_TRADING:
        return True
    t = now.time()
    win = STRATEGY_WINDOWS.get("GAMMA_SQUEEZE", {"start": "13:30", "end": "15:10"})
    return (datetime.strptime(win["start"], "%H:%M").time()
            <= t <
            datetime.strptime(win["end"], "%H:%M").time())


def register() -> None:
    bus.subscribe(Topics.BAR_1M_CLOSE, on_bar_close)
    bus.subscribe(Topics.ORDER_FILL,   on_fill)
    logger.info("Strategy GAMMA_SQUEEZE registered")
