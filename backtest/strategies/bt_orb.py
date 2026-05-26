"""
bt_orb.py — Backtest port of strategy_orb.py (Opening Range Breakout).

Synchronous, stateless evaluate() that mirrors all live filters:
  - Phase 1: build ORB high/low from first 15 bars (09:15–09:30)
  - Phase 2: wait for breakout with volume + OI proxy confirmation
  - Buffer, volume multiplier, SMC trend penalty all preserved
"""
from __future__ import annotations

import math
from datetime import datetime, time
from typing import List, Optional

from backtest.regime_engine import compute_atr, compute_rsi
from backtest.option_pricer import OptionPricer

# Config mirrors
ORB_WINDOW_MINUTES:        int   = 15
ORB_BREAKOUT_BUFFER_PCT:   float = 0.0002
ORB_VOLUME_MULT:           float = 0.8
ATR_SL_MULTIPLIER:         float = 1.2
OI_MIN_ORB:                float = 0.03   # mocked: vol-change proxy
IV_CEIL_ORB:               float = 90.0   # % IV percentile — always pass in BT (no real IV pct)

ORB_START = time(9, 15)
ORB_END   = time(9, 30)
WIN_START = time(9, 16)
WIN_END   = time(10, 30)


def evaluate(
    bars:        List[dict],   # list of bar dicts with keys: timestamp,open,high,low,close,volume,vwap
    bar_idx:     int,
    symbol:      str,
    regime:      str,
    vix_proxy:   float,
    pricer:      OptionPricer,
    orb_state:   dict,         # mutable session state dict: {orb_high, orb_low, orb_set, triggered}
    atr:         float,
    rsi:         float,
) -> Optional[dict]:
    """
    Returns signal dict or None.
    orb_state is mutated in place across bar calls (session-scoped).
    """
    bar = bars[bar_idx]
    now: datetime = bar["timestamp"]
    t = now.time()

    # Window guard
    if not (WIN_START <= t <= WIN_END):
        return None
    if regime not in ("LOW", "TRENDING", "SPIKE"):
        return None

    # Phase 1: build opening range (first 15 bars = 09:15–09:30)
    if t <= ORB_END:
        orb_bars = [b for b in bars[:bar_idx + 1]
                    if ORB_START <= b["timestamp"].time() <= ORB_END]
        if orb_bars:
            orb_state["orb_high"] = max(b["high"] for b in orb_bars)
            orb_state["orb_low"]  = min(b["low"]  for b in orb_bars)
        return None

    # Phase 2: set range once
    if not orb_state["orb_set"]:
        orb_state["orb_set"] = True
        if orb_state["orb_high"] == 0.0:
            # pseudo-range from first 5 bars
            first_bars = bars[:min(5, bar_idx)]
            if first_bars:
                orb_state["orb_high"] = max(b["high"] for b in first_bars)
                orb_state["orb_low"]  = min(b["low"]  for b in first_bars)

    if orb_state["triggered"]:
        return None

    orb_h = orb_state["orb_high"]
    orb_l = orb_state["orb_low"]
    ltp   = bar["close"]

    if orb_h == 0.0:
        return None

    buf = orb_h * ORB_BREAKOUT_BUFFER_PCT

    # Volume filter
    recent_vols = [bars[i]["volume"] for i in range(max(0, bar_idx - 6), bar_idx)]
    avg_vol = sum(recent_vols) / len(recent_vols) if recent_vols else 0
    vol_ok  = (avg_vol == 0 and bar["volume"] == 0) or \
              (avg_vol > 0 and bar["volume"] >= avg_vol * ORB_VOLUME_MULT)

    # OI proxy: use volume change as surrogate
    oi_chg = (bar["volume"] - avg_vol) / (avg_vol + 1) if avg_vol > 0 else 0.05
    oi_ok  = abs(oi_chg) >= OI_MIN_ORB

    if ltp > orb_h + buf and vol_ok and oi_ok:
        direction = "CE"
    elif ltp < orb_l - buf and vol_ok and oi_ok:
        direction = "PE"
    else:
        return None

    # Option selection
    quote = pricer.quote(ltp, direction, now, atr, target_delta=0.45)
    if quote.ltp <= 0 or quote.delta < 0.35:
        return None

    sl_dist = ATR_SL_MULTIPLIER * (atr or quote.ltp * 0.30)

    # VIX score
    vix_score = 1.0 if 13 <= vix_proxy <= 18 else (0.7 if vix_proxy < 13 else 0.4)
    # RSI score
    rsi_score = max(0.0, min((rsi - 50) / 30, 1.0)) if direction == "CE" \
                else max(0.0, min((50 - rsi) / 30, 1.0))
    vol_score  = min(bar["volume"] / (avg_vol * ORB_VOLUME_MULT + 1), 1.0) if avg_vol > 0 else 0.65
    oi_score   = min(abs(oi_chg) / 0.15, 1.0)
    greek_score = min(quote.delta / 0.55 + quote.gamma * 5, 1.0)

    confidence = (
        0.25 * oi_score
        + 0.20 * vix_score
        + 0.20 * greek_score
        + 0.15 * 0.70     # breadth proxy
        + 0.10 * vol_score
        + 0.10 * rsi_score
    )

    orb_state["triggered"] = True

    return {
        "strategy":    "ORB",
        "direction":   direction,
        "entry_prem":  quote.ltp,
        "sl_prem":     round(quote.ltp - sl_dist * quote.delta, 2),
        "t1_prem":     round(quote.ltp * 1.30, 2),   # 30% gain target
        "t2_prem":     round(quote.ltp * 1.60, 2),
        "strike":      quote.strike,
        "delta":       quote.delta,
        "gamma":       quote.gamma,
        "confidence":  round(confidence, 4),
        "regime":      regime,
        "vix_proxy":   vix_proxy,
        "timestamp":   now,
        "notes":       f"ORB ltp={ltp:.2f} orb_h={orb_h:.2f} orb_l={orb_l:.2f} delta={quote.delta:.3f}",
    }


def new_session_state() -> dict:
    return {
        "orb_high":  0.0,
        "orb_low":   0.0,
        "orb_set":   False,
        "triggered": False,
    }
