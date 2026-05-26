"""
bt_mean_rev.py — Backtest port of strategy_mean_rev.py (Bollinger Band Mean Reversion).

Mirrors all live filters:
  - BB band width contracting (squeeze state)
  - Price touches upper/lower band with RSI divergence
  - Theta filter (time value ratio)
"""
from __future__ import annotations

from datetime import datetime, time
from typing import List, Optional

from backtest.regime_engine import compute_rsi, compute_bollinger, bb_bandwidth
from backtest.option_pricer import OptionPricer

MEAN_REV_BB_PERIOD:   int   = 20
MEAN_REV_BB_STD:      float = 2.0
THETA_TIME_VALUE_MIN: float = 0.10
ATR_SL_MULTIPLIER:    float = 1.0

WIN_START = time(11, 0)
WIN_END   = time(14, 30)


def evaluate(
    bars:      List[dict],
    bar_idx:   int,
    symbol:    str,
    regime:    str,
    vix_proxy: float,
    pricer:    OptionPricer,
    atr:       float,
    rsi:       float,
    mr_state:  dict,
) -> Optional[dict]:
    if regime == "SPIKE":
        return None
    if bar_idx < MEAN_REV_BB_PERIOD + 5:
        return None

    bar = bars[bar_idx]
    now: datetime = bar["timestamp"]
    t = now.time()

    if not (WIN_START <= t <= WIN_END):
        return None

    if mr_state.get("in_trade", False):
        return None

    closes = [bars[i]["close"] for i in range(bar_idx + 1)]
    upper, mid, lower = compute_bollinger(closes, MEAN_REV_BB_PERIOD, MEAN_REV_BB_STD)
    if mid == 0:
        return None

    bw = bb_bandwidth(upper, lower, mid)

    if bar_idx >= MEAN_REV_BB_PERIOD + 5:
        prev_closes = closes[:-3]
        pu, _, pl = compute_bollinger(prev_closes, MEAN_REV_BB_PERIOD, MEAN_REV_BB_STD)
        if pu > 0 and bw >= bb_bandwidth(pu, pl, (pu + pl) / 2):
            return None

    rsi_now  = compute_rsi(closes[-20:], 14)
    rsi_prev = compute_rsi(closes[-23:-3], 14)

    ltp = bar["close"]
    touch_upper = ltp >= upper * 0.998
    touch_lower = ltp <= lower * 1.002

    if touch_upper and rsi_now < rsi_prev:
        direction = "PE"
    elif touch_lower and rsi_now > rsi_prev:
        direction = "CE"
    else:
        return None

    quote = pricer.quote(ltp, direction, now, atr, target_delta=0.35)
    if quote.ltp <= 0 or not (0.25 <= quote.delta <= 0.50):
        return None

    intrinsic = max(0.0, ltp - quote.strike) if direction == "CE" \
                else max(0.0, quote.strike - ltp)
    tv_ratio = (quote.ltp - intrinsic) / quote.ltp if quote.ltp > 0 else 0.0
    if tv_ratio < THETA_TIME_VALUE_MIN:
        return None

    sl_dist = ATR_SL_MULTIPLIER * (atr or quote.ltp * 0.30)
    vix_score   = 1.0 if vix_proxy < 13 else 0.6
    greek_score = min(quote.delta / 0.45 + quote.gamma * 5, 1.0)
    mom_score   = min(abs(rsi_now - rsi_prev) / 10, 1.0)
    confidence  = 0.25*0.85 + 0.20*vix_score + 0.20*greek_score + 0.15*0.60 + 0.10*0.65 + 0.10*mom_score

    mr_state["in_trade"] = True

    return {
        "strategy":   "MEAN_REV",
        "direction":  direction,
        "entry_prem": quote.ltp,
        "sl_prem":    round(quote.ltp - sl_dist * quote.delta, 2),
        "t1_prem":    round(quote.ltp * 1.22, 2),
        "t2_prem":    round(quote.ltp * 1.45, 2),
        "strike":     quote.strike,
        "delta":      quote.delta,
        "gamma":      quote.gamma,
        "confidence": round(confidence, 4),
        "regime":     regime,
        "vix_proxy":  vix_proxy,
        "timestamp":  now,
        "notes":      f"MeanRev {direction} bb_u={upper:.2f} bb_l={lower:.2f} tv={tv_ratio:.3f}",
    }


def new_session_state() -> dict:
    return {"in_trade": False, "bars_held": 0}
