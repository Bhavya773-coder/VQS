"""
regime_engine.py — Replicates core/regime_classifier.py for backtesting.

Uses ATR-derived VIX proxy (no live VIX feed in backtest) to classify
each 1-min bar into LOW / TRENDING / SPIKE regime, matching the same
thresholds as config.py: REGIME_VIX_LOW_MAX=13, REGIME_VIX_TRENDING_MAX=20.

Additionally provides rolling indicator calculations (ATR, RSI, EMA, BB)
that the strategy ports need, mirroring utils/indicators.py.
"""
from __future__ import annotations

import math
from typing import List, Tuple


# ── Config constants (mirror core/config.py) ──────────────────────────────────
REGIME_VIX_LOW_MAX:      float = 13.0
REGIME_VIX_TRENDING_MAX: float = 20.0
ATR_PERIOD:              int   = 14
REGIME_LOCK_BARS:        int   = 3


# ── Rolling Indicator Utilities ───────────────────────────────────────────────

def compute_atr(highs: List[float], lows: List[float], closes: List[float], period: int = 14) -> float:
    """Compute ATR(period) from bar arrays. Returns 0 if insufficient data."""
    if len(closes) < 2:
        return 0.0
    trs = []
    for i in range(1, len(highs)):
        tr = max(
            highs[i] - lows[i],
            abs(highs[i] - closes[i - 1]),
            abs(lows[i]  - closes[i - 1]),
        )
        trs.append(tr)
    if not trs:
        return 0.0
    n = min(period, len(trs))
    return sum(trs[-n:]) / n


def compute_ema(closes: List[float], period: int) -> float:
    """Compute EMA(period). Returns last close if insufficient data."""
    if len(closes) < period:
        return closes[-1] if closes else 0.0
    k = 2.0 / (period + 1)
    ema = sum(closes[:period]) / period
    for price in closes[period:]:
        ema = price * k + ema * (1 - k)
    return round(ema, 4)


def compute_rsi(closes: List[float], period: int = 14) -> float:
    """Compute RSI(period). Returns 50 if insufficient data."""
    if len(closes) < period + 1:
        return 50.0
    gains, losses = [], []
    for i in range(1, len(closes)):
        chg = closes[i] - closes[i - 1]
        gains.append(max(chg, 0))
        losses.append(max(-chg, 0))
    avg_gain = sum(gains[-period:]) / period
    avg_loss = sum(losses[-period:]) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return round(100 - 100 / (1 + rs), 2)


def compute_bollinger(
    closes: List[float], period: int = 20, std_mult: float = 2.0
) -> Tuple[float, float, float]:
    """Returns (upper, mid, lower). Returns (0,0,0) if insufficient data."""
    if len(closes) < period:
        return 0.0, 0.0, 0.0
    window = closes[-period:]
    mid = sum(window) / period
    variance = sum((x - mid) ** 2 for x in window) / period
    std = math.sqrt(variance)
    return round(mid + std_mult * std, 2), round(mid, 2), round(mid - std_mult * std, 2)


def bb_bandwidth(upper: float, lower: float, mid: float) -> float:
    """Bollinger Band Bandwidth = (upper - lower) / mid."""
    return (upper - lower) / mid if mid > 0 else 0.0


# ── VIX Proxy & Regime Classification ────────────────────────────────────────

def estimate_vix_from_atr(atr: float, price: float) -> float:
    """
    Convert ATR to a VIX-like annualised volatility estimate (in VIX points).

    Formula: daily_sigma = atr * sqrt(390) / price  (390 bars/day)
             vix_proxy = daily_sigma * sqrt(252) * 100
    """
    if price <= 0 or atr <= 0:
        return 15.0  # neutral default
    daily_sigma = atr * math.sqrt(390) / price
    vix_proxy = daily_sigma * math.sqrt(252) * 100
    return round(min(max(vix_proxy, 5.0), 60.0), 2)


def classify_regime(vix_proxy: float) -> str:
    """
    Classify market regime using same thresholds as core/regime_classifier.py.

    LOW:      VIX proxy ≤ 13   (calm, range-bound)
    TRENDING: VIX proxy ≤ 20   (directional, moderate vol)
    SPIKE:    VIX proxy >  20  (high vol, trend/momentum plays only)
    """
    if vix_proxy <= REGIME_VIX_LOW_MAX:
        return "LOW"
    elif vix_proxy <= REGIME_VIX_TRENDING_MAX:
        return "TRENDING"
    else:
        return "SPIKE"


class RegimeEngine:
    """
    Per-session stateful regime engine.
    Maintains a regime lock to prevent flipping every bar (REGIME_LOCK_BARS).
    """

    def __init__(self):
        self._current_regime = "TRENDING"
        self._lock_counter   = 0
        self._vix_proxy      = 15.0

    def update(
        self,
        highs:  List[float],
        lows:   List[float],
        closes: List[float],
    ) -> Tuple[str, float]:
        """
        Update regime using the latest bars. Returns (regime, vix_proxy).
        """
        atr = compute_atr(highs, lows, closes, ATR_PERIOD)
        price = closes[-1] if closes else 1.0
        self._vix_proxy = estimate_vix_from_atr(atr, price)
        new_regime = classify_regime(self._vix_proxy)

        if new_regime != self._current_regime:
            self._lock_counter += 1
            if self._lock_counter >= REGIME_LOCK_BARS:
                self._current_regime = new_regime
                self._lock_counter   = 0
        else:
            self._lock_counter = 0

        return self._current_regime, self._vix_proxy

    def reset(self):
        self._current_regime = "TRENDING"
        self._lock_counter   = 0
        self._vix_proxy      = 15.0

    @property
    def regime(self) -> str:
        return self._current_regime

    @property
    def vix_proxy(self) -> float:
        return self._vix_proxy
