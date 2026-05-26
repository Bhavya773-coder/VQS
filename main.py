"""
main.py — entry point for the Dhan scalping engine.

Boot sequence:
  1. Register all event bus modules
  2. fetch_all(): futures IDs + option chain + prev_close (blocking, ~8s)
  3. Apply session data to MarketState
  4. start_feed(): launches WebSocket daemon thread (returns immediately)
  5. option_chain_loader.run_forever(): background REST poll every 3 min
  6. execution_engine.run_reconcile_loop(): 60s ghost-position sync (NEW v4)
  7. run_session_clock(): runs forever, drives session windows

v4 (v5 alpha-maximised):
  - asyncio.create_task(execution_engine.run_reconcile_loop()) added after
    feed starts. Detects manual exits via Dhan app, cancels orphan SL orders.
"""
from __future__ import annotations
import asyncio
import logging
import os
import signal as _signal
import sys
from datetime import datetime

from dotenv import load_dotenv

load_dotenv()

import logging.handlers

os.makedirs("logs", exist_ok=True)

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s | %(levelname)-8s | %(name)-30s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.handlers.TimedRotatingFileHandler(
            f"logs/engine.log",
            when="midnight",
            interval=1,
            backupCount=7,
            encoding="utf-8",
        ),
    ],
)

logging.getLogger("websockets").setLevel(logging.WARNING)
logging.getLogger("urllib3").setLevel(logging.WARNING)
logging.getLogger("requests").setLevel(logging.WARNING)
logging.getLogger("dhanhq").setLevel(logging.INFO)

logger = logging.getLogger("main")

# ── Imports after logging ──────────────────────────────────────────────────────
from core.config import PAPER_TRADE, DHAN_CLIENT_ID, DHAN_API_TOKEN
from core.event_bus import bus, Topics
from core.token_manager import generate_and_refresh_token, validate_token_age
from core.market_state import MarketState
from core.feed_handler import start_feed
from core.session_manager import run_session_clock
from core import instrument_master
from core import option_chain_loader
from core import market_data
from core import warmup_loader
import core.regime_classifier           as regime_classifier
import risk.risk_engine                 as risk_engine
import execution.execution_engine       as execution_engine
import strategies.strategy_orb          as strategy_orb
import strategies.strategy_vwap         as strategy_vwap
import strategies.strategy_squeeze      as strategy_squeeze
import strategies.strategy_ema          as strategy_ema
import strategies.strategy_mean_rev     as strategy_mean_rev
import strategies.strategy_microstructure as strategy_microstructure
import strategies.strategy_vwap_pursuit    as strategy_vwap_pursuit
import strategies.strategy_gamma_squeeze   as strategy_gamma_squeeze
import utils.audit_logger               as audit_logger
import utils.notifier                   as notifier
import utils.performance_tracker        as performance_tracker
import utils.session_pnl_tracker        as session_pnl_tracker
import utils.regime_guard               as regime_guard
import utils.trend_classifier           as trend_classifier
import core.hft_pipeline as hft_pipeline
from signals import alpha_pipeline

state = MarketState()


def _apply_session_data() -> None:
    for sym, close in instrument_master.PREV_CLOSE.items():
        if sym in state.instruments:
            state.instruments[sym].prev_close = close
            logger.info("prev_close applied: %s = %.2f", sym, close)

    chain_counts = {
        sym: len(v) for sym, v in instrument_master.INITIAL_OPTION_CHAIN.items()
    }
    if chain_counts:
        logger.info("Option chain pre-loaded: %s strikes", chain_counts)
    else:
        logger.warning(
            "Option chain empty at startup — strategies will wait for "
            "first REST poll (5s after feed connects). "
            "Check Dhan API plan includes option chain access."
        )


def _register_all() -> None:
    audit_logger.register()
    performance_tracker.register()
    notifier.register()
    regime_classifier.register()
    market_data.register()
    risk_engine.register()
    execution_engine.register()
    strategy_orb.register()
    strategy_vwap.register()
    strategy_squeeze.register()
    strategy_ema.register()
    strategy_mean_rev.register()
    strategy_microstructure.register()
    strategy_vwap_pursuit.register()
    strategy_gamma_squeeze.register()
    session_pnl_tracker.register()
    regime_guard.register()
    trend_classifier.register()
    hft_pipeline.register()
    alpha_pipeline.register()
    logger.info("All modules registered on event bus")


async def _main() -> None:
    logger.info("=" * 60)
    logger.info("Dhan Scalping Engine v8 starting")
    logger.info("Client ID : %s", DHAN_CLIENT_ID)
    logger.info("Mode      : %s",
                "PAPER TRADE" if PAPER_TRADE else "*** LIVE TRADING ***")
    logger.info("=" * 60)

    logger.info("Checking / refreshing Dhan access token...")
    generate_and_refresh_token()
    validate_token_age()

    from core.token_manager import check_token_or_abort
    if not PAPER_TRADE and not check_token_or_abort():
        logger.critical(
            "No valid DHAN_API_TOKEN — aborting.\n"
            "  Run:  python update_token.py\n"
            "  Then restart main.py"
        )
        return

    if not PAPER_TRADE:
        logger.warning(
            "LIVE TRADING MODE ACTIVE — "
            "confirm .env token is fresh and capital is correct."
        )

    import importlib
    import core.config as _cfg
    importlib.reload(_cfg)
    from core.config import PAPER_TRADE as _PT, DHAN_CLIENT_ID as _CID, DHAN_API_TOKEN as _TOK
    logger.info("Token loaded (length=%d)", len(_TOK))

    _register_all()

    logger.info("Loading session data (futures + option chain)...")
    await asyncio.get_event_loop().run_in_executor(
        None, instrument_master.fetch_all, DHAN_API_TOKEN, DHAN_CLIENT_ID
    )
    _apply_session_data()

    if instrument_master.BOOT_ABORT:
        logger.critical("=" * 60)
        logger.critical("BOOT ABORTED — critical instrument master failure:")
        for w in instrument_master.BOOT_WARNINGS:
            logger.critical("  %s", w)
        logger.critical("Fix the issue and restart before trading.")
        logger.critical("=" * 60)
        return

    if instrument_master.BOOT_WARNINGS:
        logger.warning("Boot warnings (non-fatal):")
        for w in instrument_master.BOOT_WARNINGS:
            logger.warning("  %s", w)

    logger.info("Loading historical warm-up bars...")
    try:
        from dhanhq import dhanhq as DhanHQ
        _dhan = DhanHQ(DHAN_CLIENT_ID, DHAN_API_TOKEN)
        await asyncio.get_event_loop().run_in_executor(
            None, warmup_loader.load_history, _dhan
        )
    except Exception as e:
        logger.warning("Warm-up skipped: %s — engine will build bars live", e)

    await start_feed()
    await notifier.send_session_start()

    hft_pipeline.reset_session()
    alpha_pipeline.reset_session()

    # Background tasks
    asyncio.create_task(option_chain_loader.run_forever())
    asyncio.create_task(_stale_tick_monitor())

    # ── v4 NEW: Reconciliation loop ─────────────────────────────────────────────
    # One-time startup sync + background loop
    await execution_engine.startup_reconcile()
    asyncio.create_task(execution_engine.run_reconcile_loop())
    # asyncio.create_task(execution_engine.run_naked_sl_monitor())  # Function is missing from execution_engine.py
    logger.info("Reconciliation loop task started")

    await run_session_clock()


async def _stale_tick_monitor() -> None:
    from core.session_manager import _in_trading_session
    import asyncio as _asyncio
    STALE_SECONDS   = 8
    PANIC_THRESHOLD = 30
    logger.info("Stale-tick monitor started (threshold: %ds)", STALE_SECONDS)
    await _asyncio.sleep(30)

    while True:
        await _asyncio.sleep(2)
        now = datetime.now()
        if not _in_trading_session(now.time()):
            continue

        last = state.last_tick_time
        age  = (now - last).total_seconds() if last else 0

        if age > STALE_SECONDS:
            state.kill_switch_active = True
            logger.critical(f"STALE FEED: {age:.1f}s - Kill switch latched.")
            if age > PANIC_THRESHOLD:
                logger.critical("FEED DEAD > 30s: Emergency Flattening All Positions!")
                await bus.publish(Topics.KILL_SWITCH, {"reason": "dead_feed_panic"}, source="main")
        else:
            if state.kill_switch_active and age < 2:
                state.kill_switch_active = False
                logger.info("Feed recovered. Kill switch deactivated.")


def _shutdown(sig, frame) -> None:
    logger.info("Shutdown received — writing session summary")
    try:
        audit_logger.write_summary_at_close()
    except Exception:
        pass
    sys.exit(0)


if __name__ == "__main__":
    _signal.signal(_signal.SIGINT,  _shutdown)
    _signal.signal(_signal.SIGTERM, _shutdown)
    asyncio.run(_main())
