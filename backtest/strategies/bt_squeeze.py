"""
bt_squeeze.py — Backtest port of strategy_squeeze.py (Short Covering Squeeze).

OI snapshots are not available in 1-min OHLCV, so we use a synthetic proxy:
  - OI drop proxy = rolling decrease in volume × price (notional proxy)
  - Price rise confirmation preserved exactly
  - 30-min cooldown preserved
"""
from __future__ import annotations

from datetime import datetime, time
from typing import List, Optional

from backtest.option_pricer import OptionPricer

SQUEEZE_OI_DROP_PCT:    float = 0.05
SQUEEZE_PRICE_RISE_PCT: float = 0.003
ATR_SL_MULTIPLIER:      float = 1.2

WIN_START = time(9, 25)
WIN_END   = time(15, 0)


def evaluate(
    bars:          List[dict],
    bar_idx:       int,
    symbol:        str,
    regime:        str,
    vix_proxy:     float,
    pricer:        OptionPricer,
    atr:           float,
    rsi:           float,
    sq_state:      dict,   # {last_signal_ts}
) -> Optional[dict]:
    if regime not in ("TRENDING", "SPIKE"):
        return None
    if bar_idx < 30:
        return None

    bar = bars[bar_idx]
    now: datetime = bar["timestamp"]
    t = now.time()

    if not (WIN_START <= t <= WIN_END):
        return None

    # 30-min cooldown
    last_ts = sq_state.get("last_signal_ts")
    if last_ts and (now - last_ts).total_seconds() < 1800:
        return None

    # OI proxy: notional volume rolling decrease over last 6 bars
    recent_notional = [bars[i]["volume"] * bars[i]["close"] for i in range(bar_idx - 5, bar_idx + 1)]
    if len(recent_notional) < 3:
        return None

    notional_start  = recent_notional[0]
    notional_latest = recent_notional[-1]
    oi_drop_proxy   = (notional_start - notional_latest) / (notional_start + 1) \
                      if notional_start > 0 else 0.0

    # Price rise over last 30 bars
    start_price  = bars[bar_idx - 29]["close"] if bar_idx >= 29 else bars[0]["close"]
    price_rise   = (bar["close"] - start_price) / (start_price + 1e-9)

    if not (oi_drop_proxy >= SQUEEZE_OI_DROP_PCT and price_rise >= SQUEEZE_PRICE_RISE_PCT):
        return None

    # Accelerating OI drop check
    if len(recent_notional) >= 4:
        prev_drop = (recent_notional[-3] - recent_notional[-2]) / (recent_notional[-3] + 1)
        curr_drop = (recent_notional[-2] - recent_notional[-1]) / (recent_notional[-2] + 1)
        if curr_drop <= prev_drop:
            return None

    quote = pricer.quote(bar["close"], "CE", now, atr, target_delta=0.45)
    if quote.ltp <= 0 or not (0.35 <= quote.delta <= 0.65) or quote.gamma < 0.03:
        return None

    sl_dist   = ATR_SL_MULTIPLIER * (atr or quote.ltp * 0.30)
    vix_score = 1.0 if vix_proxy > 16 else 0.7
    greek_score = min(quote.delta / 0.55 + quote.gamma * 8, 1.0)
    vol_score   = min(bar["volume"] / (recent_notional[-2] / bar["close"] + 1), 1.0) \
                  if recent_notional[-2] > 0 else 0.6
    mom_score   = min(price_rise / SQUEEZE_PRICE_RISE_PCT, 1.0)
    oi_score    = min(oi_drop_proxy / SQUEEZE_OI_DROP_PCT, 1.0)

    confidence = (0.25*oi_score + 0.20*vix_score + 0.20*greek_score
                  + 0.15*0.68 + 0.10*vol_score + 0.10*mom_score)

    sq_state["last_signal_ts"] = now

    return {
        "strategy":   "SQUEEZE",
        "direction":  "CE",
        "entry_prem": quote.ltp,
        "sl_prem":    round(quote.ltp - sl_dist * quote.delta, 2),
        "t1_prem":    round(quote.ltp * 1.30, 2),
        "t2_prem":    round(quote.ltp * 1.60, 2),
        "strike":     quote.strike,
        "delta":      quote.delta,
        "gamma":      quote.gamma,
        "confidence": round(confidence, 4),
        "regime":     regime,
        "vix_proxy":  vix_proxy,
        "timestamp":  now,
        "notes":      f"SQUEEZE oi_drop={oi_drop_proxy:.3f} price_rise={price_rise:.4f}",
    }


def new_session_state() -> dict:
    return {"last_signal_ts": None}
