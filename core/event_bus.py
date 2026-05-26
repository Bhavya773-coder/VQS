"""
event_bus.py — lightweight async pub/sub event bus.
All inter-module communication flows through here.
No module holds a reference to any other module directly.
"""
from __future__ import annotations
import asyncio
import logging
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Coroutine, Dict, List, Optional

logger = logging.getLogger(__name__)


@dataclass
class Event:
    topic: str
    payload: Any
    timestamp: datetime = field(default_factory=datetime.now)
    source: str = ""


# ── Topic constants ───────────────────────────────────────────────────────────
class Topics:
    TICK            = "tick"
    OI_SNAPSHOT     = "oi_snapshot"
    OPTION_TICK     = "option_tick"   # per-contract option tick (ltp, oi, bid, ask, security_id)
    OPTION_CHAIN    = "option_chain"
    VIX_UPDATE      = "vix_update"
    BAR_1M_CLOSE    = "bar_1m_close"
    REGIME_CHANGE   = "regime_change"
    SIGNAL          = "signal"
    ORDER_REQUEST   = "order_request"
    ORDER_FILL      = "order_fill"
    ORDER_CANCEL    = "order_cancel"
    POSITION_UPDATE = "position_update"
    KILL_SWITCH     = "kill_switch"
    SESSION_EVENT   = "session_event"


Handler = Callable[[Event], Coroutine]


class EventBus:
    _instance: Optional[EventBus] = None

    def __new__(cls) -> EventBus:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._handlers: Dict[str, List[Handler]] = defaultdict(list)
        return cls._instance

    def subscribe(self, topic: str, handler: Handler) -> None:
        if handler in self._handlers[topic]:
            return
        self._handlers[topic].append(handler)
        logger.debug("Subscribed %s to topic '%s'", handler.__qualname__, topic)

    def unsubscribe(self, topic: str, handler: Handler) -> None:
        self._handlers[topic] = [h for h in self._handlers[topic] if h != handler]

    async def publish(self, topic: str, payload: Any, source: str = "") -> None:
        event = Event(topic=topic, payload=payload, source=source)
        handlers = list(self._handlers.get(topic, []))
        if not handlers:
            return
        await asyncio.gather(
            *[self._safe_call(h, event) for h in handlers],
            return_exceptions=True,
        )

    @staticmethod
    async def _safe_call(handler: Handler, event: Event) -> None:
        try:
            await handler(event)
        except Exception as exc:
            logger.exception(
                "Handler %s raised on topic '%s': %s",
                handler.__qualname__, event.topic, exc
            )


bus = EventBus()
