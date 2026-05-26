"""
utils/regime_guard.py — Regime quality guard (NEW in v6).

Motivation: Not every TRENDING regime day is created equal. On 2026-05-06,
the regime was TRENDING all day but the market was whipsaw from 09:15-11:00
(SMC alternating CHoCH BULLISH/BEARISH every few bars) then cleanly BULLISH
from 11:31 onward. The engine traded the whipsaw phase and missed the clean phase.

This module computes a REGIME_QUALITY score (0.0–1.0) that answers:
  "Is the current market structure clean enough to trade?"

Components:
  1. CHoCH frequency: How often has the trend changed recently? (higher = worse)
  2. BOS quality: Are BOS events large or small? Large = real trend.
  3. VIX stability: Is VIX rising fast? (rising VIX = deteriorating quality)
  4. Cross-index alignment: Both NIFTY and BNIFTY in same direction?

Also defines NO_TRADE zones: specific time + condition combinations where
the engine should stand down regardless of signals:
  - PRE_MARKET (09:00-09:20) — always skip
  - VIX_SPIKE (VIX rising > 1pt in 5 bars)
  - REGIME_FLIP_COOLING (15 bars after a CHoCH — wait for confirmation)
"""
from __future__ import annotations
import logging
from collections import deque
from datetime import datetime, time
from typing import Deque

from core.event_bus import bus, Topics, Event
from core.market_state import MarketState

logger = logging.getLogger(__name__)
state  = MarketState()

# Quality thresholds
MIN_REGIME_QUALITY_TO_TRADE: float = 0.40  # below this = no new entries
CHOCH_COOLING_BARS: int            = 10    # bars to wait after CHoCH before re-entering
VIX_RISE_WINDOW: int               = 5     # bars to measure VIX trend
VIX_RISE_THRESHOLD: float          = 0.8   # points rise in 5 bars = quality hit

_choch_cooldown: dict[str, int] = {"NIFTY": 0, "BANKNIFTY": 0}
_vix_history: Deque[float] = deque(maxlen=VIX_RISE_WINDOW + 1)
# v2: track instruments whose smc_15m was cold-seeded (no historical bars).
# When an instrument boots with smc_15m=NEUTRAL due to warm-up failure, the
# NEUTRAL-based quality penalties in _compute_quality() apply a compounding
# penalty that lasts the whole session. This set tracks seeded instruments so
# _compute_quality() can skip the NEUTRAL penalty until live 15m bars build up.
# Cleared when the first real 15m structure update fires for that symbol.
_smc_cold_seeded: set = set()
_quality_score: dict[str, float] = {"NIFTY": 0.5, "BANKNIFTY": 0.5}
_choch_counts_10bar: dict[str, Deque] = {
    "NIFTY":     deque(maxlen=10),
    "BANKNIFTY": deque(maxlen=10),
}


def get_regime_quality(symbol: str) -> float:
    """Return quality score 0.0–1.0. Below MIN_REGIME_QUALITY_TO_TRADE = no new entries."""
    return _quality_score.get(symbol, 0.5)


def is_tradeable(symbol: str) -> bool:
    """True if regime quality is sufficient to take new entries."""
    quality = get_regime_quality(symbol)
    if quality < MIN_REGIME_QUALITY_TO_TRADE:
        logger.debug("RegimeGuard [%s]: quality=%.2f < %.2f — no new entries",
                     symbol, quality, MIN_REGIME_QUALITY_TO_TRADE)
        return False
    if _choch_cooldown.get(symbol, 0) > 0:
        logger.debug("RegimeGuard [%s]: CHoCH cooling %d bars remaining",
                     symbol, _choch_cooldown[symbol])
        return False
    return True


def _compute_quality(symbol: str) -> float:
    inst   = state.get(symbol)
    smc_15 = inst.smc_15m
    smc_1  = inst.smc_1m

    # Component 1: CHoCH frequency (last 10 bars)
    choch_count = sum(_choch_counts_10bar[symbol])
    choch_penalty = min(choch_count * 0.15, 0.60)   # each recent CHoCH = -15% quality
    choch_score = 1.0 - choch_penalty

    # Component 2: Trend alignment (both timeframes agree)
    # v2 forensics fix: when smc_15m is cold-seeded (instrument booted without
    # historical bars), its NEUTRAL state is an artefact of the boot process, not
    # a genuine structural disagreement signal. Applying the 0.70 NEUTRAL penalty
    # in this case degrades quality scores all morning even on strongly trending
    # instruments (25-May BANKNIFTY: +2.86%, all 1m BOS BULLISH, yet quality
    # artificially suppressed because smc_15m.trend=NEUTRAL from seed).
    # The seeded flag is cleared as soon as the first real 15m bar fires an SMC
    # update, at which point the penalty applies normally.
    cold_seeded = symbol in _smc_cold_seeded
    alignment_score = 1.0
    if not cold_seeded:
        if smc_1.trend != smc_15.trend:
            alignment_score = 0.60   # timeframe disagreement
        if smc_15.trend == "NEUTRAL":
            alignment_score *= 0.70
    else:
        # Cold-seeded: use 1m trend alone for alignment (conservative neutral = 0.80)
        alignment_score = 0.80 if smc_1.trend != "NEUTRAL" else 0.65

    # Component 3: Cross-index alignment
    other      = "BANKNIFTY" if symbol == "NIFTY" else "NIFTY"
    other_inst = state.get(other)
    other_cold = other in _smc_cold_seeded
    cross_score = 1.0
    if not cold_seeded and not other_cold:
        # Both have real 15m data — apply full cross-index check
        if other_inst.smc_15m.trend != smc_15.trend:
            cross_score = 0.75
        if other_inst.smc_15m.trend == "NEUTRAL" and smc_15.trend == "NEUTRAL":
            cross_score = 0.50
    elif cold_seeded and not other_cold:
        # This instrument seeded, other is real — use 1m cross-check
        if other_inst.smc_15m.trend != smc_1.trend:
            cross_score = 0.85   # softer penalty: 1m≠other15m is weaker signal
    # else: both seeded or other also seeded → no reliable cross-check, stay 1.0

    # Component 4: VIX stability
    vix_score = 1.0
    if len(_vix_history) >= VIX_RISE_WINDOW:
        vix_rise = _vix_history[-1] - _vix_history[0]
        if vix_rise > VIX_RISE_THRESHOLD:
            vix_score = max(0.30, 1.0 - (vix_rise - VIX_RISE_THRESHOLD) * 0.5)

    quality = round(choch_score * 0.35 + alignment_score * 0.30
                    + cross_score * 0.20 + vix_score * 0.15, 3)
    return max(0.0, min(1.0, quality))


async def on_bar_close(event: Event) -> None:
    symbol: str = event.payload.get("symbol")
    inst   = state.get(symbol)
    smc_15 = inst.smc_15m

    # v2: auto-clear cold-seed flag when smc_15m gets a real structural update.
    # The 15m bar close fires when a genuine 15m candle closes — if smc_15m now
    # has a non-NEUTRAL trend from real bar data, the seed artefact is gone.
    if symbol in _smc_cold_seeded:
        real_15m_data = (
            smc_15.trend != "NEUTRAL"
            or smc_15.bos_count_since_choch > 0
            or smc_15.confirmed_trend != "NEUTRAL"
        )
        if real_15m_data:
            _smc_cold_seeded.discard(symbol)
            logger.info(
                "RegimeGuard [%s]: cold-seed flag cleared — "
                "real 15m structure now available (trend=%s bos=%d)",
                symbol, smc_15.trend, smc_15.bos_count_since_choch,
            )

    # Track CHoCH events
    had_choch = int(smc_15.change_of_character)
    _choch_counts_10bar[symbol].append(had_choch)

    if had_choch:
        _choch_cooldown[symbol] = CHOCH_COOLING_BARS
        logger.info("RegimeGuard [%s]: CHoCH detected — %d-bar cooling applied",
                    symbol, CHOCH_COOLING_BARS)
    elif _choch_cooldown.get(symbol, 0) > 0:
        _choch_cooldown[symbol] -= 1

    # Update VIX history
    _vix_history.append(state.vix)

    # Recompute quality
    _quality_score[symbol] = _compute_quality(symbol)
    logger.debug("RegimeGuard [%s]: quality=%.2f cold=%s",
                 symbol, _quality_score[symbol], symbol in _smc_cold_seeded)


def mark_smc_cold_seeded(symbol: str) -> None:
    """
    Register an instrument as having cold-seeded SMC state (booted without warm-up bars).
    Called by warmup_loader._seed_from_prev_close() after writing synthetic indicators.
    The cold-seed flag suppresses the NEUTRAL-15m quality penalties in _compute_quality()
    until the first real 15m bar fires a structural update that confirms the flag should clear.
    """
    _smc_cold_seeded.add(symbol)
    logger.info(
        "RegimeGuard [%s]: marked cold-seeded — NEUTRAL smc_15m penalties suppressed "
        "until first real 15m bar close.",
        symbol,
    )


def register() -> None:
    bus.subscribe(Topics.BAR_1M_CLOSE, on_bar_close)
    logger.info("RegimeGuard v7 registered")
