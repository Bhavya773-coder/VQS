"""
notifier.py — session start/end notifications (stub).
Logs session events. Extend with Telegram/email if desired.
"""
from __future__ import annotations
import logging
from core.event_bus import bus, Topics, Event
from core.market_state import MarketState

logger = logging.getLogger(__name__)
state  = MarketState()


async def send_session_start() -> None:
    logger.info(
        "Session armed | Nifty LTP=%.2f | BankNifty LTP=%.2f | Regime=%s",
        state.get("NIFTY").ltp,
        state.get("BANKNIFTY").ltp,
        state.regime,
    )


async def on_kill_switch(event: Event) -> None:
    logger.critical(
        "SESSION KILLED | reason=%s | P&L=₹%.2f",
        event.payload.get("reason"),
        state.session_pnl,
    )


def register() -> None:
    bus.subscribe(Topics.KILL_SWITCH, on_kill_switch)
    logger.info("Notifier registered")