"""
bt_ema.py — Backtest port of strategy_ema.py (9/21 EMA Crossover).

Mirrors all 5 live filters:
  1. EMA fast/slow crossover
  2. Price vs VWAP confirmation
  3. Volume > 1.1× 20-bar average
  4. VIX < 30
  5. 30-minute cooldown per direction
"""
from __future__ import annotations

from datetime import datetime, time
from typing import List, Optional

from backtest.regime_engine import compute_ema
from backtest.option_pricer import OptionPricer

# Config mirrors
EMA_FAST:         int   = 5
EMA_SLOW:         int   = 21
EMA_VOLUME_MULT:  float = 1.1
ATR_SL_MULTIPLIER: float = 1.2

WIN_START = time(9, 16)
WIN_END   = time(14, 45)


def evaluate(
    bars:       List[dict],
    bar_idx:    int,
    symbol:     str,
    regime:     str,
    vix_proxy:  float,
    pricer:     OptionPricer,
    atr:        float,
    rsi:        float,
    ema_state:  dict,    # {prev_fast, prev_slow, last_ce_ts, last_pe_ts}
) -> Optional[dict]:
    if regime not in ("TRENDING", "SPIKE"):
        return None
    if bar_idx < EMA_SLOW + 2:
        return None

    bar = bars[bar_idx]
    now: datetime = bar["timestamp"]
    t = now.time()

    if not (WIN_START <= t <= WIN_END):
        return None

    # VIX filter
    if vix_proxy > 30:
        return None

    closes = [bars[i]["close"] for i in range(bar_idx + 1)]
    curr_fast = compute_ema(closes, EMA_FAST)
    curr_slow = compute_ema(closes, EMA_SLOW)
    prev_fast = ema_state["prev_fast"]
    prev_slow = ema_state["prev_slow"]
    ema_state["prev_fast"] = curr_fast
    ema_state["prev_slow"] = curr_slow

    if prev_fast == 0 or prev_slow == 0:
        return None

    crossed_up   = prev_fast <= prev_slow and curr_fast > curr_slow
    crossed_down = prev_fast >= prev_slow and curr_fast < curr_slow
    if not (crossed_up or crossed_down):
        return None

    direction = "CE" if crossed_up else "PE"
    curr_vwap = bar.get("vwap", bar["close"])

    # VWAP confirmation filter
    if direction == "CE" and bar["close"] < curr_vwap:
        return None
    if direction == "PE" and bar["close"] > curr_vwap:
        return None

    # Volume filter
    if bar_idx >= 21:
        avg_vol_20 = sum(bars[i]["volume"] for i in range(bar_idx - 20, bar_idx)) / 20
        if avg_vol_20 > 0 and bar["volume"] < avg_vol_20 * EMA_VOLUME_MULT:
            return None
    else:
        return None

    # 30-min cooldown per direction
    last_ts = ema_state.get(f"last_{direction.lower()}_ts")
    if last_ts and (now - last_ts).total_seconds() < 1800:
        return None

    ema_state[f"last_{direction.lower()}_ts"] = now

    quote = pricer.quote(bar["close"], direction, now, atr, target_delta=0.45)
    if quote.ltp <= 0 or quote.delta < 0.35:
        return None

    sl_dist = ATR_SL_MULTIPLIER * (atr or quote.ltp * 0.30)
    ema_spread = abs(curr_fast - curr_slow)

    vix_score   = 1.0 if 13 <= vix_proxy <= 18 else 0.5
    greek_score = min(quote.delta / 0.55 + quote.gamma * 4, 1.0)
    mom_score   = min(ema_spread / (curr_slow * 0.003 + 1e-9), 1.0)
    vol_score   = min(bar["volume"] / (avg_vol_20 * EMA_VOLUME_MULT + 1), 1.0)

    confidence = (
        0.25 * 0.70    # OI proxy
        + 0.20 * vix_score
        + 0.20 * greek_score
        + 0.15 * 0.72   # breadth
        + 0.10 * vol_score
        + 0.10 * mom_score
    )

    return {
        "strategy":   "EMA",
        "direction":  direction,
        "entry_prem": quote.ltp,
        "sl_prem":    round(quote.ltp - sl_dist * quote.delta, 2),
        "t1_prem":    round(quote.ltp * 1.28, 2),
        "t2_prem":    round(quote.ltp * 1.55, 2),
        "strike":     quote.strike,
        "delta":      quote.delta,
        "gamma":      quote.gamma,
        "confidence": round(confidence, 4),
        "regime":     regime,
        "vix_proxy":  vix_proxy,
        "timestamp":  now,
        "notes":      f"EMA {direction} fast={curr_fast:.2f} slow={curr_slow:.2f} vwap={curr_vwap:.2f}",
    }


def new_session_state() -> dict:
    return {
        "prev_fast":    0.0,
        "prev_slow":    0.0,
        "last_ce_ts":   None,
        "last_pe_ts":   None,
    }
