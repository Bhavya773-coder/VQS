"""
utils/session_pnl_tracker.py — Real-time session P&L tracker (NEW in v6).

Motivation: The current system has no live visibility into:
  1. Which strategy is making vs losing money today
  2. How close we are to the daily kill-switch threshold
  3. Whether to reduce sizing as the session progresses

This module:
  - Tracks realized + unrealized P&L per strategy, per session
  - Computes drawdown from peak (separate from global kill-switch)
  - Publishes SESSION_STATS events every 5 minutes for notifier
  - Logs attribution table at every hard exit

Alpha improvement: once we have per-strategy P&L attribution,
we can auto-pause underperforming strategies mid-session
(STRATEGY_PAUSE_LOSS_PCT) without waiting for the rolling 20-session
window in performance_tracker.py to catch up.

v2 changes (2026-05-25 EOD forensics):
  - STRATEGY_INTRADAY_PAUSE_LOSS raised -2000 → -3000 (was triggering on single normal-loss
    trades; the original trade that triggered it was -₹2463, a one-sigma loser on a day
    that closed +₹14k for the instrument).
  - Auto-recovery: if strategy P&L recovers to STRATEGY_PAUSE_RECOVERY_PCT (50%) of the
    loss floor, the pause is automatically cleared. Previously the pause was permanent
    for the day even after the session went net positive.
  - Log clarity: PAUSED annotation now shows [DISPLAY-PAUSED] to make explicit that
    risk_engine is NOT blocked (session_pnl_tracker.is_paused_today() is cosmetic only;
    the authoritative risk block is performance_tracker.is_paused() rolling 20-session).
  - Separate on-pause and on-unpause events logged at WARNING so they appear without
    enabling DEBUG.
"""
from __future__ import annotations
import logging
from datetime import datetime
from typing import Dict

from core.event_bus import bus, Topics, Event
from core.market_state import MarketState

logger = logging.getLogger(__name__)
state  = MarketState()

# Thresholds
# v2: raised from -2000 to -3000. Context: the 25-May trade that triggered the
# original -2000 pause was a -₹2463 first-loss on a session that ultimately delivered
# +₹14k of theoretical alpha. A single-trade loss that is < 1R should not freeze a
# strategy for the day. -3000 represents ~1.5 avg trades at 2-lot sizing.
STRATEGY_INTRADAY_PAUSE_LOSS: float   = -3000.0
# Auto-recovery: once strategy P&L recovers to (PAUSE_FLOOR × RECOVERY_PCT), unpause.
# 0.50 means: if floor=-3000, unpause when P&L reaches -1500 (net recovery of ₹1500).
# This prevents permanent lockout on days with intraday reversals.
STRATEGY_PAUSE_RECOVERY_PCT: float    = 0.50
DAILY_GOAL_PCT: float                 = 0.020   # 2% of capital = ₹2,000 daily target
SESSION_STATS_INTERVAL_BARS: int    = 5         # log attribution every 5 bars

# Per-strategy realized P&L for today's session
_strategy_pnl: Dict[str, float]    = {}
_strategy_trades: Dict[str, int]   = {}
_strategy_wins: Dict[str, int]     = {}
_paused_intraday: set               = set()
_session_peak_pnl: float           = 0.0
_bar_count: int                     = 0


def record_trade_exit(strategy_id: str, pnl: float) -> None:
    """Call this from execution_engine after each close."""
    global _session_peak_pnl
    if strategy_id not in _strategy_pnl:
        _strategy_pnl[strategy_id]   = 0.0
        _strategy_trades[strategy_id] = 0
        _strategy_wins[strategy_id]   = 0

    _strategy_pnl[strategy_id]    += pnl
    _strategy_trades[strategy_id] += 1
    if pnl > 0:
        _strategy_wins[strategy_id] += 1

    total = sum(_strategy_pnl.values())
    _session_peak_pnl = max(_session_peak_pnl, total)

    # Intraday pause trigger
    if (_strategy_pnl[strategy_id] <= STRATEGY_INTRADAY_PAUSE_LOSS
            and strategy_id not in _paused_intraday):
        _paused_intraday.add(strategy_id)
        recovery_level = STRATEGY_INTRADAY_PAUSE_LOSS * (1.0 - STRATEGY_PAUSE_RECOVERY_PCT)
        logger.warning(
            "SessionTracker: %s DISPLAY-PAUSED — strategy P&L ₹%.0f ≤ floor ₹%.0f. "
            "NOTE: risk_engine is NOT blocked (only performance_tracker.is_paused() "
            "triggers a hard block). Auto-recovery threshold: ₹%.0f.",
            strategy_id,
            _strategy_pnl[strategy_id],
            STRATEGY_INTRADAY_PAUSE_LOSS,
            recovery_level,
        )

    # Auto-recovery: unpause when P&L recovers to STRATEGY_PAUSE_RECOVERY_PCT of floor
    elif strategy_id in _paused_intraday:
        recovery_level = STRATEGY_INTRADAY_PAUSE_LOSS * (1.0 - STRATEGY_PAUSE_RECOVERY_PCT)
        if _strategy_pnl[strategy_id] >= recovery_level:
            _paused_intraday.discard(strategy_id)
            logger.warning(
                "SessionTracker: %s AUTO-UNPAUSED — P&L recovered to ₹%.0f "
                "(recovery threshold ₹%.0f, floor ₹%.0f)",
                strategy_id,
                _strategy_pnl[strategy_id],
                recovery_level,
                STRATEGY_INTRADAY_PAUSE_LOSS,
            )

    _log_attribution()


def is_paused_today(strategy_id: str) -> bool:
    """
    True if this strategy has been display-paused due to intraday loss threshold.
    IMPORTANT: this flag does NOT block risk_engine. It is cosmetic only.
    The authoritative trading block is performance_tracker.is_paused() which
    uses the rolling 20-session expectancy model.
    """
    return strategy_id in _paused_intraday


def session_pause_summary() -> dict:
    """Return a structured status dict for the operator dashboard / notifier."""
    return {
        strat: {
            "pnl":       round(_strategy_pnl.get(strat, 0), 2),
            "trades":    _strategy_trades.get(strat, 0),
            "wins":      _strategy_wins.get(strat, 0),
            "paused":    strat in _paused_intraday,
            "floor":     STRATEGY_INTRADAY_PAUSE_LOSS,
            "recovery":  round(STRATEGY_INTRADAY_PAUSE_LOSS * (1 - STRATEGY_PAUSE_RECOVERY_PCT), 2),
        }
        for strat in _strategy_pnl
    }


def session_total_pnl() -> float:
    return sum(_strategy_pnl.values())


def daily_goal_reached(capital: float) -> bool:
    return session_total_pnl() >= capital * DAILY_GOAL_PCT


def peak_drawdown_pct() -> float:
    total = session_total_pnl()
    if _session_peak_pnl <= 0:
        return 0.0
    return round((total - _session_peak_pnl) / abs(_session_peak_pnl), 4)


def _log_attribution() -> None:
    if not _strategy_pnl:
        return
    total = session_total_pnl()
    logger.info("=== Session Attribution ===")
    for strat, pnl in sorted(_strategy_pnl.items(), key=lambda x: -x[1]):
        trades = _strategy_trades.get(strat, 0)
        wins   = _strategy_wins.get(strat, 0)
        wr     = (wins / trades * 100) if trades > 0 else 0
        paused = " [DISPLAY-PAUSED]" if strat in _paused_intraday else ""   # display only — risk_engine uses performance_tracker.is_paused()
        logger.info("  %-20s ₹%+7.0f  %d/%d trades (%.0f%% WR)%s",
                    strat, pnl, wins, trades, wr, paused)
    logger.info("  %-20s ₹%+7.0f  TOTAL", "SESSION", total)
    logger.info("==========================")


async def on_bar_close(event: Event) -> None:
    global _bar_count
    _bar_count += 1
    if _bar_count % SESSION_STATS_INTERVAL_BARS == 0:
        _log_attribution()


async def on_session_event(event: Event) -> None:
    action = event.payload.get("action")
    if action in ("close_position", "trade_exited"):
        reason = event.payload.get("reason", "")
        if reason == "hard_exit_time":
            _log_attribution()


def reset_session() -> None:
    """Call at session start to clear previous day's data."""
    global _session_peak_pnl, _bar_count
    _strategy_pnl.clear()
    _strategy_trades.clear()
    _strategy_wins.clear()
    _paused_intraday.clear()
    _session_peak_pnl = 0.0
    _bar_count = 0
    logger.info("SessionPnLTracker: session reset")


def register() -> None:
    bus.subscribe(Topics.BAR_1M_CLOSE,  on_bar_close)
    bus.subscribe(Topics.SESSION_EVENT, on_session_event)
    logger.info("SessionPnLTracker v7 registered")
