"""
indicators.py — stateless technical indicator functions.

v5 additions:
  - option_atr(): rolling ATR of an option's own LTP (for TSL step calibration)
All existing functions unchanged.
"""
from __future__ import annotations
import math
from typing import List, Optional
from core.market_state import OHLCBar


def ema(values: List[float], period: int) -> float:
    if len(values) < period:
        return sum(values) / len(values) if values else 0.0
    k = 2.0 / (period + 1)
    result = values[0]
    for v in values[1:]:
        result = v * k + result * (1 - k)
    return round(result, 4)


def sma(values: List[float], period: int) -> float:
    if not values:
        return 0.0
    subset = values[-period:]
    return round(sum(subset) / len(subset), 4)


def atr(bars: List[OHLCBar], period: int = 14) -> float:
    if len(bars) < 2:
        return 0.0
    trs: List[float] = []
    for i in range(1, len(bars)):
        h  = bars[i].high
        l  = bars[i].low
        pc = bars[i - 1].close
        tr = max(h - l, abs(h - pc), abs(l - pc))
        trs.append(tr)
    if len(trs) < period:
        return round(sum(trs) / len(trs), 2) if trs else 0.0
    return round(sum(trs[-period:]) / period, 2)


def option_atr(ltp_history: List[float], period: int = 5) -> float:
    """
    v5: Rolling ATR of an option's own LTP sequence.
    Used for TSL step calibration (replaces fixed %-of-premium steps).
    ltp_history: list of recent option LTP values (e.g. bars_1m option LTPs).
    Returns average |change| over last `period` observations.
    """
    if len(ltp_history) < 2:
        return 0.0
    subset = ltp_history[-period - 1:]
    changes = [abs(subset[i] - subset[i - 1]) for i in range(1, len(subset))]
    if not changes:
        return 0.0
    return round(sum(changes) / len(changes), 2)


def rsi(values: List[float], period: int = 14) -> float:
    if len(values) < period + 1:
        return 50.0
    gains, losses = [], []
    for i in range(1, len(values)):
        diff = values[i] - values[i - 1]
        gains.append(max(diff, 0.0))
        losses.append(max(-diff, 0.0))
    avg_gain = sum(gains[-period:]) / period
    avg_loss = sum(losses[-period:]) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return round(100 - (100 / (1 + rs)), 2)


def vwap(bars: List[OHLCBar]) -> float:
    cum_pv = sum(((b.high + b.low + b.close) / 3) * b.volume for b in bars)
    cum_v  = sum(b.volume for b in bars)
    if cum_v == 0:
        return bars[-1].close if bars else 0.0
    return round(cum_pv / cum_v, 2)


def bollinger_bands(
    values: List[float], period: int = 20, std_mult: float = 2.0
) -> tuple[float, float, float]:
    if len(values) < period:
        m = sma(values, len(values))
        return m, m, m
    subset   = values[-period:]
    mid      = sum(subset) / period
    variance = sum((x - mid) ** 2 for x in subset) / period
    sd       = math.sqrt(variance)
    upper    = round(mid + std_mult * sd, 2)
    lower    = round(mid - std_mult * sd, 2)
    return upper, round(mid, 2), lower


def bb_bandwidth(upper: float, lower: float, mid: float) -> float:
    if mid == 0:
        return 0.0
    return round((upper - lower) / mid, 6)


def pivot_high(bars: List[OHLCBar], lookback: int = 5) -> Optional[float]:
    if len(bars) < lookback * 2 + 1:
        return None
    idx       = len(bars) - lookback - 1
    candidate = bars[idx].high
    left      = all(bars[i].high <= candidate for i in range(idx - lookback, idx))
    right     = all(bars[i].high <= candidate for i in range(idx + 1, idx + lookback + 1))
    return candidate if (left and right) else None


def pivot_low(bars: List[OHLCBar], lookback: int = 5) -> Optional[float]:
    if len(bars) < lookback * 2 + 1:
        return None
    idx       = len(bars) - lookback - 1
    candidate = bars[idx].low
    left      = all(bars[i].low >= candidate for i in range(idx - lookback, idx))
    right     = all(bars[i].low >= candidate for i in range(idx + 1, idx + lookback + 1))
    return candidate if (left and right) else None


def iv_percentile(iv_history: List[float], current_iv: float) -> float:
    if not iv_history:
        return 50.0
    below = sum(1 for v in iv_history if v <= current_iv)
    return round(100 * below / len(iv_history), 1)


def supertrend(
    bars: List[OHLCBar], 
    period: int = 10, 
    multiplier: float = 3.0,
    prev_st: float = 0.0,
    prev_dir: str = "NEUTRAL"
) -> tuple[float, str, bool]:
    """
    Computes SuperTrend for the latest bar.
    Returns (value, direction, flipped_this_bar).
    """
    if len(bars) < period:
        return 0.0, "NEUTRAL", False

    # ATR(10)
    _tr_list = []
    for i in range(len(bars) - period, len(bars)):
        if i == 0: continue
        _b = bars[i]
        _pb = bars[i-1]
        _tr_list.append(max(
            _b.high - _b.low,
            abs(_b.high - _pb.close),
            abs(_b.low - _pb.close)
        ))
    
    _atr = sum(_tr_list) / len(_tr_list) if _tr_list else 1.0
    
    last_bar = bars[-1]
    hl2 = (last_bar.high + last_bar.low) / 2
    upper = round(hl2 + multiplier * _atr, 2)
    lower = round(hl2 - multiplier * _atr, 2)
    
    new_dir = prev_dir
    if last_bar.close > upper:
        new_dir = "BULLISH"
        st_val = lower
    elif last_bar.close < lower:
        new_dir = "BEARISH"
        st_val = upper
    else:
        new_dir = prev_dir if prev_dir != "NEUTRAL" else "NEUTRAL"
        st_val = lower if new_dir == "BULLISH" else upper
        
    flipped = (new_dir != prev_dir and prev_dir != "NEUTRAL")
    return st_val, new_dir, flipped
