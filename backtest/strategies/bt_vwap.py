"""
bt_vwap.py — Backtest port of strategy_vwap.py (VWAP Crossover + Trend Pursuit).

Mirrors all three entry modes:
  1. Trend Pursuit: VWAP slope + price above/below VWAP
  2. Crossover: price crosses VWAP
  3. Mean Reversion: price deviates > VWAP_DEVIATION_PCT with RSI extreme

Session-scoped cooldown (no repeated signals from same bar in BT).
"""
from __future__ import annotations

from datetime import datetime, time
from typing import List, Optional

from backtest.option_pricer import OptionPricer

# Config mirrors
VWAP_DEVIATION_PCT:        float = 0.0150
VWAP_VOLUME_SPIKE_MULT:    float = 5.0
VWAP_RSI_OVERBOUGHT:       int   = 75
VWAP_RSI_OVERSOLD:         int   = 25
ATR_SL_MULTIPLIER:         float = 1.2

WIN_START = time(9, 16)
WIN_END   = time(14, 45)


def evaluate(
    bars:      List[dict],
    bar_idx:   int,
    symbol:    str,
    regime:    str,
    vix_proxy: float,
    pricer:    OptionPricer,
    atr:       float,
    rsi:       float,
    vwap_state: dict,   # {last_signal_bar}
) -> Optional[dict]:
    if bar_idx < 3:
        return None

    bar = bars[bar_idx]
    now: datetime = bar["timestamp"]
    t = now.time()

    if not (WIN_START <= t <= WIN_END):
        return None

    # No duplicate signals within 5 bars
    if bar_idx - vwap_state.get("last_signal_bar", -100) < 5:
        return None

    curr_close = bar["close"]
    curr_vwap  = bar.get("vwap", curr_close)
    if curr_vwap <= 0:
        return None

    prev_bar  = bars[bar_idx - 1]
    prev_close = prev_bar["close"]
    prev_vwap  = prev_bar.get("vwap", curr_vwap)

    dev = (curr_close - curr_vwap) / curr_vwap
    direction = None
    pursuit_mode = False

    # 1. Trend Pursuit
    if bar_idx >= 5:
        recent_vwaps = [bars[i].get("vwap", bars[i]["close"]) for i in range(bar_idx - 4, bar_idx + 1)
                        if bars[i].get("vwap", 0) > 0]
        if len(recent_vwaps) >= 3:
            vwap_slope = (recent_vwaps[-1] - recent_vwaps[0]) / (recent_vwaps[0] + 1e-9)
            if curr_close > curr_vwap and vwap_slope > 0.002:
                direction    = "CE"
                pursuit_mode = True
            elif curr_close < curr_vwap and vwap_slope < -0.002:
                direction    = "PE"
                pursuit_mode = True

    # 2. Crossover / Mean Reversion
    if not direction:
        if curr_close > curr_vwap and prev_close <= prev_vwap:
            direction = "CE"
        elif curr_close < curr_vwap and prev_close >= prev_vwap:
            direction = "PE"
        elif dev > VWAP_DEVIATION_PCT and rsi > VWAP_RSI_OVERBOUGHT:
            direction = "PE"
        elif dev < -VWAP_DEVIATION_PCT and rsi < VWAP_RSI_OVERSOLD:
            direction = "CE"

    if not direction:
        return None

    # Slope rejection
    if bar_idx >= 5:
        slope = (curr_close - bars[bar_idx - 4]["close"]) / (bars[bar_idx - 4]["close"] + 1e-9)
        if direction == "PE" and slope > 0.05:
            return None
        if direction == "CE" and slope < -0.05:
            return None

    # Volume spike rejection
    if bar_idx >= 4:
        last3_vols = [bars[i]["volume"] for i in range(bar_idx - 3, bar_idx)]
        if last3_vols and bar["volume"] > last3_vols[-1] * VWAP_VOLUME_SPIKE_MULT:
            return None

    quote = pricer.quote(curr_close, direction, now, atr, target_delta=0.45)
    if quote.ltp <= 0 or not (0.30 <= quote.delta <= 0.65):
        return None

    sl_dist = ATR_SL_MULTIPLIER * (atr or quote.ltp * 0.30)

    vix_score   = 0.9 if vix_proxy < 13 else (1.0 if vix_proxy < 18 else 0.5)
    rsi_score   = max(0.0, min((30 - rsi) / 30, 1.0)) if direction == "CE" \
                  else max(0.0, min((rsi - 70) / 30, 1.0))
    greek_score = min(quote.delta / 0.55 + quote.gamma * 4, 1.0)

    confidence = (
        0.25 * 0.65   # OI proxy (neutral)
        + 0.20 * vix_score
        + 0.20 * greek_score
        + 0.15 * 0.65   # breadth
        + 0.10 * 0.65   # volume (neutral for VWAP)
        + 0.10 * rsi_score
    )

    vwap_state["last_signal_bar"] = bar_idx

    return {
        "strategy":   "VWAP",
        "direction":  direction,
        "entry_prem": quote.ltp,
        "sl_prem":    round(quote.ltp - sl_dist * quote.delta, 2),
        "t1_prem":    round(quote.ltp * 1.25, 2),
        "t2_prem":    round(quote.ltp * 1.55, 2),
        "strike":     quote.strike,
        "delta":      quote.delta,
        "gamma":      quote.gamma,
        "confidence": round(confidence, 4),
        "regime":     regime,
        "vix_proxy":  vix_proxy,
        "timestamp":  now,
        "notes":      f"VWAP dev={dev:.4f} rsi={rsi:.1f} pursuit={pursuit_mode}",
    }


def new_session_state() -> dict:
    return {"last_signal_bar": -100}
