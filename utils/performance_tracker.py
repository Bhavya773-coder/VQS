"""
performance_tracker.py — rolling 20-session statistics engine.

v5 changes:
  - on_session_event now handles both 'close_position' and 'trade_exited'
    (v5 risk_engine publishes both; either can carry the trade data)
  - Trade data lookup uses state.open_positions to find the signal,
    since close_position payload only has trade_id + reason (not the signal)
  - _flush_session triggered by 'hard_exit_time' reason as well as window change
"""
from __future__ import annotations
import json
import logging
from pathlib import Path
from typing import Any

from core.event_bus import bus, Topics, Event
from core.market_state import MarketState

logger = logging.getLogger(__name__)
state = MarketState()

LOG_DIR        = Path("logs")
STATS_FILE     = LOG_DIR / "performance_stats.json"
ROLLING_SESSIONS = 20
MIN_EXPECTANCY_R = 0.30
_paused_strategies: set[str] = set()
_current_trades: list[dict] = []


async def on_session_event(event: Event) -> None:
    action  = event.payload.get("action")
    reason  = event.payload.get("reason", "")

    if action in ("close_position", "trade_exited"):
        trade_id = event.payload.get("trade_id", "")

        # Look up signal from state (close_position carries trade_id only)
        pos = state.open_positions.get(trade_id)
        if pos is None:
            return
        sig_data = pos.get("signal")
        if sig_data is None:
            return

        strategy_id = (sig_data.get("strategy_id") if isinstance(sig_data, dict)
                       else sig_data.strategy_id)
        direction   = (sig_data.get("direction") if isinstance(sig_data, dict)
                       else sig_data.direction)
        sl_premium  = (sig_data.get("sl_premium", 0) if isinstance(sig_data, dict)
                       else sig_data.sl_premium)
        entry_premium = pos.get("entry_premium", 0)

        # Use current LTP as exit proxy (reconcile loop already removed pos on fill)
        instrument = (sig_data.get("instrument") if isinstance(sig_data, dict)
                      else sig_data.instrument)
        inst       = state.get(instrument)
        strike     = float(sig_data.get("strike") if isinstance(sig_data, dict)
                           else sig_data.strike)
        opt        = inst.option_chain.get(strike)
        if opt:
            exit_price = opt.ce_ltp if direction == "CE" else opt.pe_ltp
        else:
            exit_price = entry_premium  # no data; treat as scratch

        if entry_premium > 0 and sl_premium > 0:
            r_multiple = _compute_r(entry_premium, exit_price, sl_premium, direction)
            _current_trades.append({
                "strategy": strategy_id,
                "r_multiple": r_multiple,
                "win": r_multiple > 0,
            })

    elif action in ("window_change", "close_position") and (
        event.payload.get("window") == "HARD_EXIT" or reason == "hard_exit_time"
    ):
        _flush_session()


def _compute_r(entry: float, exit_p: float, sl: float, direction: str) -> float:
    risk = abs(entry - sl)
    if risk == 0:
        return 0.0
    if direction == "CE":
        return round((exit_p - entry) / risk, 3)
    else:
        return round((entry - exit_p) / risk, 3)


def _flush_session() -> None:
    if not _current_trades:
        return
    stats = _load_stats()
    for trade in _current_trades:
        strat = trade["strategy"]
        if strat not in stats:
            stats[strat] = []
        stats[strat].append({"r": trade["r_multiple"], "win": trade["win"]})
        if len(stats[strat]) > ROLLING_SESSIONS * 10:
            stats[strat] = stats[strat][-ROLLING_SESSIONS * 10:]
    _save_stats(stats)
    _evaluate_strategies(stats)
    _current_trades.clear()


def _evaluate_strategies(stats: dict) -> None:
    logger.info("=== Rolling Performance Report ===")
    for strat, trades in stats.items():
        if len(trades) < 5:
            continue
        recent     = trades[-ROLLING_SESSIONS * 5:]
        wins       = [t for t in recent if t["win"]]
        win_rate   = len(wins) / len(recent)
        avg_win_r  = sum(t["r"] for t in wins) / len(wins) if wins else 0
        losses     = [t for t in recent if not t["win"]]
        avg_loss_r = sum(t["r"] for t in losses) / len(losses) if losses else 0
        expectancy = round(win_rate * avg_win_r + (1 - win_rate) * avg_loss_r, 3)

        status = "OK"
        if expectancy < MIN_EXPECTANCY_R:
            _paused_strategies.add(strat)
            status = "PAUSED"
            logger.warning("Strategy %s PAUSED — expectancy=%.3fR", strat, expectancy)
        else:
            _paused_strategies.discard(strat)

        logger.info("%s | trades=%d wr=%.1f%% exp=%.3fR | %s",
                    strat, len(recent), win_rate * 100, expectancy, status)


def is_paused(strategy_id: str) -> bool:
    return strategy_id in _paused_strategies


def _load_stats() -> dict:
    if not STATS_FILE.exists():
        return {}
    try:
        with open(STATS_FILE) as f:
            return json.load(f)
    except Exception:
        return {}


def _save_stats(stats: dict) -> None:
    LOG_DIR.mkdir(exist_ok=True)
    with open(STATS_FILE, "w") as f:
        json.dump(stats, f, indent=2)


def register() -> None:
    bus.subscribe(Topics.SESSION_EVENT, on_session_event)
    logger.info("PerformanceTracker v5 registered")
