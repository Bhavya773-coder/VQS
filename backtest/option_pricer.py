"""
option_pricer.py — Black-Scholes option premium simulation for backtesting.

Since Dhan doesn't provide 1-min historical option OHLCV, we simulate option
premiums using Black-Scholes with:
  - S: underlying futures price (from 1-min bar)
  - K: strike (ATM ± N × strike_interval)
  - T: days to expiry / 365
  - r: risk-free rate (RBI repo rate proxy = 6.5%)
  - σ: IV proxy derived from rolling 14-bar ATR as % of price

This is standard practice for equity-derivative backtests. The greeks
(delta, gamma) are also computed so the strategy filters work correctly.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Optional, Tuple

import numpy as np

try:
    from scipy.stats import norm
    _SCIPY = True
except ImportError:
    _SCIPY = False
    # Fallback: fast polynomial approximation of N(x)
    def _norm_cdf(x: float) -> float:
        """Hart's approximation of standard normal CDF."""
        t = 1.0 / (1.0 + 0.2316419 * abs(x))
        poly = t * (0.319381530 + t * (-0.356563782 + t * (1.781477937 + t * (-1.821255978 + t * 1.330274429))))
        result = 1.0 - (1.0 / math.sqrt(2 * math.pi)) * math.exp(-0.5 * x * x) * poly
        return result if x >= 0 else 1.0 - result

    class norm:
        @staticmethod
        def cdf(x): return _norm_cdf(float(x))
        @staticmethod
        def pdf(x): return math.exp(-0.5 * x * x) / math.sqrt(2 * math.pi)


RISK_FREE_RATE: float = 0.065   # 6.5% RBI repo rate proxy
MIN_IV: float = 0.08            # Floor at 8% IV (options never truly zero vol)
MAX_IV: float = 1.50            # Cap at 150% IV


@dataclass
class OptionQuote:
    """Simulated option quote for one strike/direction."""
    strike:    float
    direction: str       # "CE" or "PE"
    ltp:       float     # option premium (Black-Scholes)
    delta:     float
    gamma:     float
    iv:        float
    dte:       float     # days to expiry


def _bs_price_and_greeks(
    S: float, K: float, T: float, r: float, sigma: float, option_type: str
) -> Tuple[float, float, float]:
    """
    Compute Black-Scholes price, delta, and gamma.

    Returns:
        (price, delta, gamma)
    """
    if T <= 0 or sigma <= 0 or S <= 0 or K <= 0:
        # Intrinsic value fallback
        if option_type == "CE":
            price = max(0.0, S - K)
            delta = 1.0 if S > K else 0.0
        else:
            price = max(0.0, K - S)
            delta = -1.0 if K > S else 0.0
        return price, delta, 0.0

    sqrt_T = math.sqrt(T)
    d1 = (math.log(S / K) + (r + 0.5 * sigma ** 2) * T) / (sigma * sqrt_T)
    d2 = d1 - sigma * sqrt_T

    if option_type == "CE":
        price = S * norm.cdf(d1) - K * math.exp(-r * T) * norm.cdf(d2)
        delta = float(norm.cdf(d1))
    else:
        price = K * math.exp(-r * T) * norm.cdf(-d2) - S * norm.cdf(-d1)
        delta = float(norm.cdf(d1) - 1)

    gamma = float(norm.pdf(d1)) / (S * sigma * sqrt_T)
    price = max(0.01, round(price, 2))
    return price, round(delta, 4), round(gamma, 6)


def estimate_iv_from_atr(atr: float, price: float) -> float:
    """
    Proxy IV from rolling ATR as a fraction of price, annualised.
    ATR is in absolute points; we scale to % then annualise by √252.

    Rule of thumb: 1-min ATR ≈ daily σ / √390 (390 1-min bars/day)
    Daily σ annualised × √252 = IV.
    """
    if price <= 0 or atr <= 0:
        return 0.20
    daily_sigma = atr * math.sqrt(390) / price   # annualise per-minute vol
    annual_iv = daily_sigma * math.sqrt(252)
    return float(np.clip(annual_iv, MIN_IV, MAX_IV))


def days_to_expiry(current_date, expiry_date) -> float:
    """Return calendar days to expiry, minimum 0.25 (6 hours)."""
    if hasattr(current_date, "date"):
        current_date = current_date.date()
    if hasattr(expiry_date, "date"):
        expiry_date = expiry_date.date()
    delta = (expiry_date - current_date).days
    return max(0.25, float(delta))


def find_best_strike(
    underlying: float,
    direction: str,
    dte: float,
    iv: float,
    strike_interval: float = 50.0,
    target_delta: float = 0.45,
    scan_strikes: int = 8,
) -> OptionQuote:
    """
    Scan strikes from OTM to find the one with delta closest to target_delta.

    For CE: scan strikes at ATM, ATM+1, ATM+2, ... ATM+scan_strikes
    For PE: scan strikes at ATM, ATM-1, ATM-2, ... ATM-scan_strikes
    """
    atm = round(underlying / strike_interval) * strike_interval
    T = dte / 365.0

    best: Optional[OptionQuote] = None
    best_delta_diff = float("inf")

    for i in range(-2, scan_strikes + 1):   # allow slight ITM too
        if direction == "CE":
            K = atm + i * strike_interval
        else:
            K = atm - i * strike_interval

        if K <= 0:
            continue

        price, delta, gamma = _bs_price_and_greeks(
            underlying, K, T, RISK_FREE_RATE, iv, direction
        )
        abs_delta = abs(delta)
        diff = abs(abs_delta - target_delta)

        if diff < best_delta_diff:
            best_delta_diff = diff
            best = OptionQuote(
                strike    = K,
                direction = direction,
                ltp       = price,
                delta     = abs_delta,
                gamma     = gamma,
                iv        = iv,
                dte       = dte,
            )

    if best is None:
        # Fallback: ATM
        K = atm
        price, delta, gamma = _bs_price_and_greeks(
            underlying, K, T, RISK_FREE_RATE, iv, direction
        )
        best = OptionQuote(
            strike    = K,
            direction = direction,
            ltp       = price,
            delta     = abs(delta),
            gamma     = gamma,
            iv        = iv,
            dte       = dte,
        )

    return best


def get_option_premium(
    underlying: float,
    strike: float,
    direction: str,
    dte: float,
    iv: float,
) -> float:
    """Get current option premium for an open position (for SL/T1 monitoring)."""
    T = max(dte / 365.0, 1 / 365.0)
    price, _, _ = _bs_price_and_greeks(
        underlying, strike, T, RISK_FREE_RATE, iv, direction
    )
    return price


class OptionPricer:
    """
    Stateful pricer that tracks DTE and IV per bar for open positions.
    """

    def __init__(self, symbol: str, expiry_date):
        self.symbol = symbol
        self.expiry_date = expiry_date
        self.strike_interval = 50.0 if symbol == "NIFTY" else 100.0

    def quote(
        self,
        underlying: float,
        direction: str,
        current_date,
        atr: float,
        target_delta: float = 0.45,
    ) -> OptionQuote:
        dte = days_to_expiry(current_date, self.expiry_date)
        iv  = estimate_iv_from_atr(atr, underlying)
        return find_best_strike(
            underlying      = underlying,
            direction       = direction,
            dte             = dte,
            iv              = iv,
            strike_interval = self.strike_interval,
            target_delta    = target_delta,
        )

    def current_premium(
        self,
        underlying: float,
        strike: float,
        direction: str,
        current_date,
        atr: float,
    ) -> float:
        dte = days_to_expiry(current_date, self.expiry_date)
        iv  = estimate_iv_from_atr(atr, underlying)
        return get_option_premium(underlying, strike, direction, dte, iv)
