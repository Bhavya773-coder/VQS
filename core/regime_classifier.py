"""
regime_classifier.py — Layer 2.

Runtime-5 fix: cap lock at 3 minutes (not 5 bars) to prevent freeze during
               fast VIX spikes. Add PCR override: if PCR > 1.5 and OI building,
               force SPIKE regardless of VIX to catch tail risk events.
"""
from __future__ import annotations
import logging
from datetime import datetime, timedelta
from typing import Optional

from core.config import (
    REGIME_VIX_LOW_MAX, REGIME_VIX_TRENDING_MAX,
)
from core.event_bus import bus, Topics, Event
from core.market_state import MarketState

logger = logging.getLogger(__name__)
state = MarketState()

# Runtime-5: time-based lock (3 min) instead of bar-count lock (5 bars)
# 5 bars at 1-min = 5 min freeze — too long in VIX spike
_REGIME_LOCK_MINUTES: int  = 3
_PCR_SPIKE_OVERRIDE: float = 1.5   # PCR > 1.5 forces SPIKE regardless of VIX

_last_change_ts: Optional[datetime] = None
_pending_regime: Optional[str]      = None
_pending_since:  Optional[datetime] = None


async def on_bar_close(event: Event) -> None:
    now = event.payload.get("bar").timestamp
    vix = state.vix

    new_regime = _classify(vix, now)

    if new_regime != state.regime:
        # Start or continue the pending-change timer
        if _pending_regime != new_regime:
            globals()["_pending_regime"] = new_regime
            globals()["_pending_since"]  = now
        else:
            # Check if lock period has elapsed
            elapsed = (now - _pending_since).total_seconds() / 60
            if elapsed >= _REGIME_LOCK_MINUTES:
                old = state.regime
                state.update_regime(new_regime)
                globals()["_last_change_ts"] = now
                globals()["_pending_regime"] = None
                globals()["_pending_since"]  = None
                logger.info("Regime change: %s → %s (VIX=%.2f, elapsed=%.1fmin)",
                            old, new_regime, vix, elapsed)
                await bus.publish(
                    Topics.REGIME_CHANGE,
                    {"regime": new_regime, "vix": vix, "prev": old},
                    source="regime_classifier",
                )
    else:
        # Regime matches — cancel any pending change
        globals()["_pending_regime"] = None
        globals()["_pending_since"]  = None

    _apply_pcr_overlay()


def _classify(vix: float, now: datetime) -> str:
    # PCR override: extreme put skew signals panic regardless of VIX
    for symbol in ("NIFTY", "BANKNIFTY"):
        inst = state.get(symbol)
        if inst.pcr > _PCR_SPIKE_OVERRIDE and inst.total_oi > inst.prev_oi:
            logger.debug("PCR override: %s PCR=%.2f → SPIKE", symbol, inst.pcr)
            return "SPIKE"

    if vix <= REGIME_VIX_LOW_MAX:
        return "LOW"
    elif vix <= REGIME_VIX_TRENDING_MAX:
        return "TRENDING"
    else:
        return "SPIKE"


def _apply_pcr_overlay() -> None:
    for symbol in ("NIFTY", "BANKNIFTY"):
        inst = state.get(symbol)
        # Corrected option-writing bias: 
        # PCR < 0.75 + rising OI = heavy Call writing (Bearish resistance)
        inst.bearish_bias = (inst.pcr < 0.75 and inst.total_oi > inst.prev_oi)
        # PCR > 1.25 + rising OI = heavy Put writing (Bullish support)
        inst.bullish_bias = (inst.pcr > 1.25 and inst.total_oi > inst.prev_oi)


def register() -> None:
    bus.subscribe(Topics.BAR_1M_CLOSE, on_bar_close)
    logger.info("RegimeClassifier registered")
