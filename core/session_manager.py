"""
session_manager.py — intraday session clock.

Fix: HARD_EXIT kill-switch only fires when engine is inside a live trading
     session (09:00–15:30). Outside those hours the window is NO_TRADING
     and no kill-switch is triggered. This prevents the engine being
     killed immediately when started for testing outside market hours.
"""
from __future__ import annotations
import asyncio
import logging
from datetime import datetime, time

from core.config import SESSION, INSTRUMENTS
from core.event_bus import bus, Topics
from core.market_state import MarketState

logger = logging.getLogger(__name__)
state = MarketState()

_current_window: str = "PRE"

# Trading session boundaries — only arm kill-switch inside these
_SESSION_START = time(9, 0)
_SESSION_END   = time(15, 30)


async def run_session_clock() -> None:
    global _current_window
    logger.info("Session clock started")

    while True:
        now = datetime.now()
        t   = now.time()
        new_window = _classify_window(t)

        if new_window != _current_window:
            _current_window = new_window
            logger.info("Session window → %s at %s",
                        new_window, t.strftime("%H:%M:%S"))
            await bus.publish(
                Topics.SESSION_EVENT,
                {"action": "window_change", "window": new_window, "time": t},
                source="session_manager",
            )

            # Only trigger hard exit when actually inside a live session
            if new_window == "HARD_EXIT" and _in_trading_session(t):
                logger.critical("Hard exit time — triggering kill-switch")
                await bus.publish(
                    Topics.KILL_SWITCH,
                    {"reason": "hard_exit_time"},
                    source="session_manager",
                )

        await asyncio.sleep(1)


def _in_trading_session(t: time) -> bool:
    """True only between 09:00 and 15:30 — prevents spurious kills outside hours."""
    return _SESSION_START <= t <= _SESSION_END


def _classify_window(t: time) -> str:
    # Outside market hours → NO_TRADING (safe idle state)
    if t < _SESSION_START or t > _SESSION_END:
        return "NO_TRADING"

    s = SESSION
    windows = [
        (time(9,  0),                             "PRE"),
        (time(9, 15),                             "FREEZE"),
        (_parse(s["freeze_end"]),                 "ORB_OBSERVE"),
        (_parse(s["orb_end"]),                    "PEAK"),
        (_parse(s["peak_end"]),                   "MIDDAY"),
        (_parse(s["midday_end"]),                 "AFTERNOON"),
        (_parse(s["squareoff_window"]),            "SQUAREOFF"),
        (_parse(s["no_new_entries"]),              "EXITS_ONLY"),
        (_parse(s["hard_exit"]),                  "HARD_EXIT"),
    ]
    active = "PRE"
    for start, label in windows:
        if t >= start:
            active = label
    return active


def _parse(t_str: str) -> time:
    h, m = map(int, t_str.split(":"))
    return time(h, m)


def is_expiry_day(symbol: str) -> bool:
    from core.instrument_master import EXPIRY_DATES
    today = datetime.now().date()
    actual_expiry = EXPIRY_DATES.get(symbol)
    if actual_expiry:
        return str(today) == actual_expiry
    # Fallback
    return datetime.now().weekday() == INSTRUMENTS[symbol]["option_expiry_day"]


def current_window() -> str:
    return _current_window
