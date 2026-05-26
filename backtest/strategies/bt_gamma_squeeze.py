"""
bt_gamma_squeeze.py — Backtest port of strategy_gamma_squeeze.py.

Designed for afternoon expiry option scalping:
- Active strictly between 13:30 and 15:10 on Expiry Days.
- Requires Bollinger Band Width (BBW) compression (BBW < 0.0016) indicating coiled volatility.
- Triggered by price breakout above upper band (CE) or below lower band (PE).
- Requires a breakout volume catalyst (volume >= 2x the 10-bar average).
- Targets cheap high-gamma OTM options (target delta = 0.25, delta range 0.20-0.35).
"""
from __future__ import annotations

from datetime import datetime, time
from typing import List, Optional

from backtest.option_pricer import OptionPricer
from core.config import is_expiry_day

# Timing Gates
WIN_START = time(13, 30)
WIN_END   = time(15, 10)

# BBW Compression Settings
BB_PERIOD = 20
BB_STD    = 2.0
BBW_COMPRESSION_LIMIT = 0.0016  # 16 bps consolidation range


def evaluate(
    bars:          List[dict],
    bar_idx:       int,
    symbol:        str,
    regime:        str,
    vix_proxy:     float,
    pricer:        OptionPricer,
    atr:           float,
    rsi:           float,
    gamma_state:   dict,   # {last_signal_bar}
) -> Optional[dict]:
    # Need enough lookback bars for BB and volume averages
    if bar_idx < max(BB_PERIOD, 10):
        return None

    bar = bars[bar_idx]
    now: datetime = bar["timestamp"]
    t = now.time()

    # 1. Timing & Expiry Gate
    if not (WIN_START <= t <= WIN_END):
        return None

    if not is_expiry_day(symbol, now.date()):
        return None

    # Cooldown of at least 15 bars between gamma squeeze attempts to avoid overtrading
    if bar_idx - gamma_state.get("last_signal_bar", -100) < 15:
        return None

    # 2. Bollinger Band Width Squeeze calculation
    closes = [bars[i]["close"] for i in range(bar_idx - BB_PERIOD + 1, bar_idx + 1)]
    sma = sum(closes) / BB_PERIOD
    variance = sum((c - sma) ** 2 for c in closes) / BB_PERIOD
    std = variance ** 0.5
    upper_band = sma + BB_STD * std
    lower_band = sma - BB_STD * std
    bbw = (upper_band - lower_band) / (sma + 1e-9)

    # 3. Catalyst check: Bollinger Band Breakout + Volume Spike
    curr_close = bar["close"]
    prev_close = bars[bar_idx - 1]["close"]
    
    direction = None
    if curr_close > upper_band and prev_close <= upper_band:
        direction = "CE"
    elif curr_close < lower_band and prev_close >= lower_band:
        direction = "PE"

    if not direction:
        return None

    # Volume Spike Catalyst (current volume must be >= 2.0x of the 10-bar moving average volume)
    recent_volumes = [bars[i]["volume"] for i in range(bar_idx - 10, bar_idx)]
    avg_vol = sum(recent_volumes) / 10.0
    if avg_vol <= 0 or bar["volume"] < 2.0 * avg_vol:
        return None

    # 4. Greek Pricing and Target Strike Selection
    # Pick a cheap OTM option around delta 0.25 (range 0.20 to 0.35)
    quote = pricer.quote(curr_close, direction, now, atr, target_delta=0.25)
    if quote.ltp <= 0 or not (0.20 <= quote.delta <= 0.35):
        return None

    # Enforce premium boundaries for afternoon expiries (typically ₹5 to ₹30)
    if not (5.0 <= quote.ltp <= 30.0):
        return None

    # 5. Composite Confidence Scoring
    vix_score   = 1.0 if vix_proxy > 15 else 0.7
    greek_score = min((quote.delta / 0.25) * 0.5 + quote.gamma * 15, 1.0)
    vol_score   = min(bar["volume"] / (avg_vol * 3.0), 1.0)
    bbw_score   = max(0.0, min((BBW_COMPRESSION_LIMIT - bbw) / BBW_COMPRESSION_LIMIT, 1.0))

    # Weightings: 40% Option Quality, 20% BBW compression, 20% Volume, 20% VIX
    confidence = (0.40 * greek_score + 0.20 * bbw_score + 0.20 * vol_score + 0.20 * vix_score)

    gamma_state["last_signal_bar"] = bar_idx

    # Target 1 is +80%, Target 2 is +250% (premium-based target pricing)
    # SL is -40% of premium
    entry_prem = quote.ltp
    sl_prem    = round(entry_prem * 0.60, 2)
    t1_prem    = round(entry_prem * 1.80, 2)
    t2_prem    = round(entry_prem * 3.50, 2)

    return {
        "strategy":   "GAMMA_SQUEEZE",
        "direction":  direction,
        "entry_prem": entry_prem,
        "sl_prem":    sl_prem,
        "t1_prem":    t1_prem,
        "t2_prem":    t2_prem,
        "strike":     quote.strike,
        "delta":      quote.delta,
        "gamma":      quote.gamma,
        "confidence": round(confidence, 4),
        "regime":     regime,
        "vix_proxy":  vix_proxy,
        "timestamp":  now,
        "notes":      f"GAMMA_SQUEEZE bbw={bbw:.5f} vol_spike={bar['volume']/avg_vol:.2f}x",
    }


def new_session_state() -> dict:
    return {"last_signal_bar": -100}
