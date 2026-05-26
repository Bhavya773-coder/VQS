"""
utils/trend_classifier.py — Trend strength classifier.

NEW in v6. Reads SMC structure and classifies the current trend as:
  STRONG_BULL / BULL / NEUTRAL / BEAR / STRONG_BEAR

Also tracks consecutive BOS count since last CHoCH, which is used by
the risk_engine trend strength gate (TREND_STRENGTH_MIN_BOS).

Why this matters: on 2026-05-06, NIFTY had 6+ consecutive bullish BOS
from 13:56 onward. Every signal during that phase should have been a
high-conviction CE entry. Instead the engine treated each bar independently.
This module gives the rest of the pipeline a persistent trend score.

Published on every BAR_1M_CLOSE as a property of MarketStructure.
Also computes:
  - bos_count_since_choch: int (patched onto smc_15m at runtime)
  - trend_score: float 0.0–1.0 (composite signal quality)
  - is_strong_trend: bool
"""
from __future__ import annotations
import logging
from typing import Dict
from core.market_state import MarketState, MarketStructure

logger = logging.getLogger(__name__)
state  = MarketState()

# Per-symbol tracking state
_bos_counts: Dict[str, int]   = {"NIFTY": 0, "BANKNIFTY": 0}
_choch_dir:  Dict[str, str]   = {"NIFTY": "", "BANKNIFTY": ""}
_last_bos:   Dict[str, str]   = {"NIFTY": "", "BANKNIFTY": ""}
_trend_score: Dict[str, float] = {"NIFTY": 0.0, "BANKNIFTY": 0.0}


def update_trend_strength(symbol: str) -> None:
    """
    Called after every SMC structure update. Patches bos_count_since_choch
    directly onto the MarketStructure instance so risk_engine can read it.

    v10: Tracks bos_count relative to confirmed_trend changes, not raw CHoCH.
    A CHoCH resets the count only when confirmed_trend actually flips
    (i.e. after CHoCH_CONFIRM_BOS BOS in the new direction).
    """
    inst   = state.get(symbol)
    smc_15 = inst.smc_15m
    smc_1  = inst.smc_1m

    # Detect confirmed_trend flip (2-BOS confirmed CHoCH)
    # This is when we truly reset the BOS streak — not on the raw CHoCH fire
    current_confirmed = smc_15.confirmed_trend or smc_15.trend
    if current_confirmed and current_confirmed != _choch_dir.get(symbol, ""):
        old_dir = _choch_dir.get(symbol, "")
        _choch_dir[symbol]  = current_confirmed
        _bos_counts[symbol] = 0
        if old_dir:  # don't log on first boot
            logger.info("TrendClassifier [%s]: confirmed_trend → %s — BOS streak reset",
                        symbol, current_confirmed)

    # Detect new BOS in same direction as current confirmed trend
    current_bos = smc_15.last_bos_price
    prev_bos    = _last_bos.get(symbol, "")
    if current_bos and str(current_bos) != str(prev_bos):
        _last_bos[symbol] = str(current_bos)
        trend = smc_15.confirmed_trend or smc_15.trend
        if trend == _choch_dir.get(symbol, "") and trend != "NEUTRAL":
            _bos_counts[symbol] += 1
            logger.info("TrendClassifier [%s]: BOS #%d in %s direction",
                        symbol, _bos_counts[symbol], trend)

    # Patch bos_count onto smc_15m so risk_engine can access it
    smc_15.bos_count_since_choch = _bos_counts[symbol]

    # Compute trend score (0.0–1.0)
    count = _bos_counts[symbol]
    score = min(1.0, count / 4.0)   # 4 BOS = full score

    # Boost if 1m and 15m trends align
    if smc_1.trend == smc_15.trend and smc_15.trend != "NEUTRAL":
        score = min(1.0, score * 1.25)

    _trend_score[symbol] = round(score, 3)


def get_trend_score(symbol: str) -> float:
    return _trend_score.get(symbol, 0.0)


def get_bos_count(symbol: str) -> int:
    return _bos_counts.get(symbol, 0)


def is_strong_trend(symbol: str, direction: str, min_bos: int = 2) -> bool:
    """Returns True if current trend is confirmed and strong in `direction`."""
    inst   = state.get(symbol)
    smc_15 = inst.smc_15m
    trend_dir = "BULLISH" if direction == "CE" else "BEARISH"
    return (smc_15.trend == trend_dir and _bos_counts.get(symbol, 0) >= min_bos)

from core.event_bus import bus, Topics, Event

async def on_bar_close(event: Event) -> None:
    symbol: str = event.payload.get("symbol")
    update_trend_strength(symbol)

def register() -> None:
    bus.subscribe(Topics.BAR_1M_CLOSE, on_bar_close)
    logger.info("TrendClassifier v6 registered")
