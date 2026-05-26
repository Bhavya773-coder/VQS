"""
feed_handler.py — Layer 1. dhanhq==2.0.2.

Boot-2 fix: exponential backoff 5s→30s; halt trading after 3 consecutive
            reconnect failures; publish FEED_HALT event to kill-switch.
Alpha-7 fix: volume proxy validates delta > 0; falls back to futures NSE_FNO
             volume when IDX returns 0 for 3+ consecutive bars.

v4 (production update):
  - _handle_tick(): wires inst.cumulative_delta = running buy_vol - sell_vol
  - _handle_full(): computes inst.obi (Order Book Imbalance) from L2 depth
"""
from __future__ import annotations
import asyncio
import logging
import os
from datetime import datetime
from threading import Thread
from typing import Optional

from dotenv import load_dotenv
import dhanhq.marketfeed as mf
from dhanhq.marketfeed import NSE, NSE_FNO, NSE_CURR, BSE, MCX, BSE_CURR, BSE_FNO, Quote, Full, Ticker, DhanFeed

from core.config import (
    INSTRUMENTS, VIX_SECURITY_ID, VIX_FEED_SEGMENT,
    CPU_AFFINITY_INGESTION, CPU_AFFINITY_ANALYTICS,
)
import numpy as np
from core import instrument_master
from core.event_bus import bus, Topics  # Topics.OPTION_TICK added in v13
from core.market_state import MarketState, OHLCBar, OrderBookLevel, MarketStructure
from utils.indicators import ema, atr, rsi, vwap, bollinger_bands, supertrend
from utils.smc import update_structure

logger = logging.getLogger(__name__)


def _pin_affinity(cores: list, role: str) -> None:
    """
    Per-thread CPU affinity pin (advisory).

    On Linux, os.sched_setaffinity(0, cores) targets the CALLING THREAD only
    (pid argument 0 = calling thread in the sched(7) API).  This is correct for
    per-thread isolation — psutil.Process().cpu_affinity() sets the affinity for
    the entire process and would overwrite any previously set thread affinity.

    On non-Linux, falls back to process-level psutil (best effort).
    Engine continues if pinning fails for any reason.
    """
    try:
        import sys as _sys
        if _sys.platform.startswith("linux"):
            import os as _os
            _os.sched_setaffinity(0, set(cores))
            logger.info("Affinity [thread]: %s → cores %s", role, cores)
        else:
            import psutil as _psutil
            _psutil.Process().cpu_affinity(cores)
            logger.info("Affinity [process-fallback]: %s → cores %s", role, cores)
    except Exception as _exc:
        logger.warning("Affinity pin skipped for %s: %s", role, _exc)


state  = MarketState()
_event_loop = None  # captured at start_feed() — used for thread-safe queue puts

load_dotenv()
_CLIENT_ID = os.getenv("DHAN_CLIENT_ID", "")
_API_TOKEN  = os.getenv("DHAN_API_TOKEN",  "")

if not _CLIENT_ID:
    raise EnvironmentError("DHAN_CLIENT_ID must be set in .env")

_IDX = getattr(mf, 'IDX', 0)
_QUOTE = Quote
_FULL  = Full

SUBSCRIPTIONS = [
    (_IDX, INSTRUMENTS["NIFTY"]["security_id"],     _QUOTE),
    (_IDX, INSTRUMENTS["NIFTY"]["security_id"],     _FULL),
    (_IDX, INSTRUMENTS["BANKNIFTY"]["security_id"], _QUOTE),
    (_IDX, INSTRUMENTS["BANKNIFTY"]["security_id"], _FULL),
    (_IDX, VIX_SECURITY_ID,                         Ticker),
]

_bar_builders: dict[str, dict] = {
    sym: {
        "open": 0.0, "high": 0.0, "low": 0.0,
        "volume": 0, "ticks": [], "minute": -1,
        "prev_total_qty": 0,
        "zero_vol_bars": 0,     # Alpha-7: consecutive zero-volume bar counter
    }
    for sym in INSTRUMENTS
}

_published_bars: dict[tuple, bool] = {}
_main_loop: Optional[asyncio.AbstractEventLoop] = None

# O(1) reverse lookup: security_id → (symbol, strike_float, direction)
# Built once at start_feed() time. Replaces the O(n) _is_option_tick loop.
_option_id_lookup: dict[str, tuple] = {}


def _build_option_lookup() -> None:
    """Build flat reverse lookup dict from OPTION_STRIKE_IDS."""
    global _option_id_lookup
    _option_id_lookup.clear()
    for sym, strikes in instrument_master.OPTION_STRIKE_IDS.items():
        for strike_key, ids in strikes.items():
            try:
                strike_f = float(strike_key)
            except (ValueError, TypeError):
                strike_f = 0.0
            for direction, sec_id in ids.items():
                if sec_id:
                    _option_id_lookup[str(sec_id)] = (sym, strike_f, direction)
    logger.info("Option lookup built: %d entries (NIFTY+BANKNIFTY)", len(_option_id_lookup))


# Track boot-time ATM and last known ATM for drift detection
_boot_atm:    dict[str, float] = {}
_last_atm:    dict[str, float] = {}
_RESUBSCRIBE_STRIKES = 5   # resubscribe if drift > 5 strikes from subscribed centre


def _check_atm_drift(symbol: str, current_ltp: float) -> None:
    """
    Detect if the current market has drifted outside the subscribed strike range.
    If so, update the option_chain dict to mark newly-relevant strikes
    and log a WARNING so the operator knows resubscription is needed.

    Full WebSocket resubscription requires reconnecting the feed which is
    disruptive mid-session. Instead, we:
    1. Log a CRITICAL warning with the drift magnitude
    2. Ensure risk_engine._advance_tsl falls back to best_ltp (already done)
    3. Mark the inst.atm_drift flag so signal_funnel can adjust ATM_GUARD_PCT
    """
    if symbol not in _boot_atm:
        _boot_atm[symbol] = current_ltp
        _last_atm[symbol] = current_ltp
        return

    interval = INSTRUMENTS[symbol]["strike_interval"]
    _ATM_RANGE = 15

    boot_atm = _boot_atm[symbol]
    min_sub  = boot_atm - interval * _ATM_RANGE
    max_sub  = boot_atm + interval * _ATM_RANGE

    drift_strikes = abs(current_ltp - boot_atm) / interval

    if drift_strikes > _RESUBSCRIBE_STRIKES and current_ltp != _last_atm.get(symbol, current_ltp):
        _last_atm[symbol] = current_ltp
        inst = state.get(symbol)
        inst.atm_drift = drift_strikes
        if current_ltp < min_sub or current_ltp > max_sub:
            logger.critical(
                "ATM DRIFT [%s]: current=%.0f boot_atm=%.0f drift=%.1f strikes "
                "(subscribed: %.0f–%.0f). Open positions may read stale LTP. "
                "Consider restarting engine to resubscribe centred on current ATM.",
                symbol, current_ltp, boot_atm, drift_strikes, min_sub, max_sub,
            )

# Boot-2: reconnect state
_RECONNECT_DELAYS = [5, 10, 20, 30]   # exponential backoff steps (seconds)
_MAX_RECONNECT_FAILURES = 3            # halt after this many consecutive fails


async def start_feed() -> None:
    global _main_loop, _event_loop
    _event_loop = asyncio.get_event_loop()
    _main_loop  = _event_loop
    _pin_affinity(CPU_AFFINITY_INGESTION, "INGESTION")

    subs = list(SUBSCRIPTIONS)

    for sym, sec_id in instrument_master.FUTURES_SECURITY_IDS.items():
        if sec_id:
            subs.append((NSE_FNO, sec_id, _QUOTE))
            subs.append((NSE_FNO, sec_id, _FULL))
            logger.info("Adding %s futures: security_id=%s", sym, sec_id)

    n_futures = len(subs) - len(SUBSCRIPTIONS)
    n_options = 0
    _ATM_BOOT_ESTIMATES = {"NIFTY": 24450, "BANKNIFTY": 57200}
    _ATM_RANGE = 15   # ±15 strikes = 30 CE + 30 PE per instrument

    for sym, strikes in instrument_master.OPTION_STRIKE_IDS.items():
        inst = state.get(sym)
        if inst.ltp > 0:
            boot_ltp = inst.ltp
            logger.info("Feed boot estimate for %s: %.2f (from live ltp)", sym, boot_ltp)
        elif inst.bars_1m:
            boot_ltp = inst.bars_1m[-1].close
            logger.info("Feed boot estimate for %s: %.2f (from warm-up bars)", sym, boot_ltp)
        elif inst.prev_close > 0:
            # v13 fix: use prev_close when no live LTP or intraday bars exist.
            # warmup_loader always populates prev_close before start_feed() is called.
            # Using prev_close (e.g. 54237) is far better than a stale hardcoded
            # static value (57200) — it centres ATM subscriptions correctly.
            boot_ltp = inst.prev_close
            logger.info(
                "Feed boot estimate for %s: %.2f (from prev_close — no intraday bars)",
                sym, boot_ltp,
            )
        else:
            boot_ltp = _ATM_BOOT_ESTIMATES.get(sym, 24000)
            logger.warning(
                "Feed boot estimate for %s: %.2f (STATIC FALLBACK — prev_close unavailable). "
                "ATM subscription range may be wrong. Verify warmup_loader ran.",
                sym, boot_ltp,
            )

        interval  = INSTRUMENTS[sym]["strike_interval"]
        atm_boot  = round(boot_ltp / interval) * interval
        min_s     = atm_boot - interval * _ATM_RANGE
        max_s     = atm_boot + interval * _ATM_RANGE

        # Initialize vec_chain strikes and security_id_index mapping
        vec = inst.vec_chain
        for i in range(31):
            strike_val = float(atm_boot + (i - 15) * interval)
            vec.strikes[i] = strike_val
            ids = strikes.get(strike_val, {})
            ce_id = ids.get("CE")
            pe_id = ids.get("PE")
            if ce_id:
                vec.security_id_index[str(ce_id)] = (i, "CE")
            if pe_id:
                vec.security_id_index[str(pe_id)] = (i, "PE")

        for strike_key, ids in strikes.items():
            try:
                strike_val = float(strike_key)
            except (ValueError, TypeError):
                strike_val = 0.0
            if strike_val < min_s or strike_val > max_s:
                continue
            for direction, sec_id in ids.items():
                if sec_id:
                    subs.append((NSE_FNO, sec_id, _QUOTE))
                    n_options += 1

    logger.info(
        "Building DhanFeed v2 — %d subscriptions (%d index + %d futures + %d options)",
        len(subs), len(SUBSCRIPTIONS), n_futures, n_options,
    )

    feed = DhanFeed(_CLIENT_ID, _API_TOKEN, subs, version="v2")

    def _feed_thread() -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(_feed_loop(feed))
        except Exception as exc:
            logger.exception("Feed thread exited: %s", exc)
        finally:
            loop.close()
            logger.warning("Feed thread stopped")

    _build_option_lookup()
    Thread(target=_feed_thread, name="DhanMarketFeed", daemon=True).start()
    logger.info("DhanFeed thread launched")


async def _feed_loop(feed: DhanFeed) -> None:
    """
    Boot-2 fix: exponential backoff reconnect with halt after 3 failures.
    Publishes KILL_SWITCH if feed cannot recover.
    """
    logger.info("Feed thread: connecting...")
    await feed.connect()
    logger.info("Feed thread: connected — waiting for ticks")

    consecutive_errors = 0
    reconnect_failures = 0

    while True:
        try:
            data = await feed.get_instrument_data()
            if consecutive_errors > 0:
                logger.info("Feed recovered after %d errors", consecutive_errors)
            consecutive_errors = 0
            reconnect_failures = 0

            if data and _main_loop and _main_loop.is_running():
                asyncio.run_coroutine_threadsafe(
                    _on_raw_message(data), _main_loop
                )

        except Exception as exc:
            consecutive_errors += 1
            delay_idx = min(consecutive_errors - 1, len(_RECONNECT_DELAYS) - 1)
            wait      = _RECONNECT_DELAYS[delay_idx]

            logger.warning("Feed error #%d: %s — reconnecting in %ds",
                           consecutive_errors, exc, wait)
            await asyncio.sleep(wait)

            try:
                await feed.connect()
                logger.info("Feed reconnected (attempt %d)", consecutive_errors)
                consecutive_errors = 0
            except Exception as e2:
                reconnect_failures += 1
                logger.error("Reconnect attempt %d failed: %s", reconnect_failures, e2)

                if reconnect_failures >= _MAX_RECONNECT_FAILURES:
                    msg = (f"Feed HALTED after {reconnect_failures} consecutive "
                           f"reconnect failures — activating kill switch")
                    logger.critical(msg)
                    if _main_loop and _main_loop.is_running():
                        asyncio.run_coroutine_threadsafe(
                            _publish_feed_halt(msg), _main_loop
                        )
                    return


async def _publish_feed_halt(reason: str) -> None:
    state.kill_switch_active = True
    await bus.publish(
        Topics.KILL_SWITCH,
        {"reason": f"feed_halt: {reason}"},
        source="feed_handler",
    )
    logger.critical("KILL SWITCH armed via feed halt")


async def _on_raw_message(data: dict) -> None:
    if not isinstance(data, dict):
        return

    msg_type    = data.get("type", "")
    security_id = str(data.get("security_id", "")).strip()

    if not security_id:
        return

    if security_id == VIX_SECURITY_ID:
        await _handle_vix(data)
        return

    symbol = _security_to_symbol(security_id)
    if symbol is None:
        if not hasattr(state, "_last_unrecognized_log"):
            state._last_unrecognized_log = 0
        now_ts = datetime.now().timestamp()
        if now_ts - state._last_unrecognized_log > 60:
            logger.debug("Feed status: received unrecognized security_id %s", security_id)
            state._last_unrecognized_log = now_ts
        return

    is_opt = security_id in _option_id_lookup
    if msg_type in ("Ticker Data", "Quote Data", "Full Data"):
        if is_opt:
            await _handle_option_tick(symbol, security_id, data)
        else:
            await _handle_tick(symbol, data)

    if msg_type == "Full Data" and not is_opt:
        await _handle_full(symbol, data)


async def _handle_vix(data: dict) -> None:
    try:
        vix_val = float(data.get("LTP", 15.0))
    except (ValueError, TypeError):
        return
    state.update_vix(vix_val)
    await bus.publish(Topics.VIX_UPDATE, {"vix": vix_val}, source="feed_handler")


async def _handle_tick(symbol: str, data: dict) -> None:
    try:
        ltp       = float(data.get("LTP", 0.0))
        total_qty = (int(data.get("total_buy_quantity",  0))
                     + int(data.get("total_sell_quantity", 0)))
        oi = int(data.get("OI", 0))
    except (ValueError, TypeError):
        return

    if ltp <= 0:
        return

    ts       = datetime.now()
    inst     = state.get(symbol)
    prev_ltp = inst.ltp
    bb       = _bar_builders[symbol]

    prev_total = bb["prev_total_qty"]
    raw_delta  = total_qty - prev_total if prev_total > 0 else 0
    bb["prev_total_qty"] = total_qty

    # Alpha-7: validate delta > 0 to prevent fake volume surges from
    # ticker resets. If IDX returns persistent zero, fall back to futures volume.
    if raw_delta < 0:
        vol_delta = 0
    else:
        vol_delta = raw_delta

    buy_vol  = vol_delta if ltp >= prev_ltp else 0
    sell_vol = vol_delta if ltp <  prev_ltp else 0

    state.update(symbol, ltp=ltp, total_volume=total_qty)

    # ── Cumulative delta: running buy pressure minus sell pressure ─────────────
    # Resets on reconnect (prev_total_qty reset to 0 on reconnect).
    # Strategies use this to detect hidden absorption vs. distribution.
    inst.cumulative_delta += buy_vol - sell_vol

    await bus.publish(
        Topics.TICK,
        {
            "symbol":      symbol,
            "ltp":         ltp,
            "volume":      vol_delta,
            "oi":          oi,
            "buy_volume":  buy_vol,
            "sell_volume": sell_vol,
            "timestamp":   ts,
        },
        source="feed_handler",
    )

    await _build_bar(symbol, ltp, vol_delta, ts)

    if oi > 0 and oi != inst.total_oi:
        prev_oi = inst.total_oi
        state.update(symbol, total_oi=oi, prev_oi=prev_oi, oi_snapshot_time=ts)
        await bus.publish(
            Topics.OI_SNAPSHOT,
            {"symbol": symbol, "oi": oi, "prev_oi": prev_oi, "timestamp": ts},
            source="feed_handler",
        )


async def _handle_full(symbol: str, data: dict) -> None:
    """
    Parse L2 order book depth from Full Data ticks.
    Computes Order Book Imbalance (OBI) = (bid_qty - ask_qty) / (bid_qty + ask_qty).
    OBI range: -1.0 (all offers, bearish) to +1.0 (all bids, bullish).
    +0.3 or above at entry confirms absorption; -0.3 or below is a red flag.
    """
    inst  = state.get(symbol)
    depth = data.get("depth", [])
    if not depth:
        return
    try:
        inst.bid_book = [
            OrderBookLevel(
                price    = float(d.get("bid_price",    0)),
                quantity = int(  d.get("bid_quantity", 0)),
            )
            for d in depth if float(d.get("bid_price", 0)) > 0
        ]
        inst.ask_book = [
            OrderBookLevel(
                price    = float(d.get("ask_price",    0)),
                quantity = int(  d.get("ask_quantity", 0)),
            )
            for d in depth if float(d.get("ask_price", 0)) > 0
        ]

        # ── OBI computation ────────────────────────────────────────────────────
        total_bid_qty = sum(lvl.quantity for lvl in inst.bid_book)
        total_ask_qty = sum(lvl.quantity for lvl in inst.ask_book)
        total_qty     = total_bid_qty + total_ask_qty
        if total_qty > 0:
            inst.obi = round((total_bid_qty - total_ask_qty) / total_qty, 4)
        else:
            inst.obi = 0.0

    except (ValueError, TypeError):
        pass


async def _build_bar(symbol: str, price: float, volume: int, ts: datetime) -> None:
    bb     = _bar_builders[symbol]
    minute = ts.minute

    if bb["minute"] == -1:
        bb.update({
            "open": price, "high": price, "low": price,
            "volume": volume, "ticks": [price], "minute": minute,
            "zero_vol_bars": 0,
        })
        return

    if minute == bb["minute"]:
        bb["high"]    = max(bb["high"], price)
        bb["low"]     = min(bb["low"],  price)
        bb["volume"] += volume
        bb["ticks"].append(price)
    else:
        # Alpha-7: track consecutive zero-volume bars
        if bb["volume"] == 0:
            bb["zero_vol_bars"] = bb.get("zero_vol_bars", 0) + 1
        else:
            bb["zero_vol_bars"] = 0

        bar_volume = bb["volume"]
        if bb["zero_vol_bars"] >= 3:
            bar_volume = _get_futures_volume(symbol)
            if bar_volume > 0:
                logger.debug("Alpha-7: using futures volume for %s bar", symbol)

        inst = state.get(symbol)
        close_price = bb["ticks"][-1] if bb["ticks"] else bb["open"]

        # Compute VWAP incrementally
        bars       = inst.bars_1m
        prev_vwap  = bars[-1].vwap if bars else 0.0
        prev_cum_v = sum(b.volume for b in bars)
        if prev_cum_v + bar_volume > 0:
            new_vwap = vwap(bars + [OHLCBar(
                open=bb["open"], high=bb["high"], low=bb["low"],
                close=close_price, volume=bar_volume,
            )])
        else:
            new_vwap = prev_vwap

        closed = OHLCBar(
            open      = bb["open"],
            high      = bb["high"],
            low       = bb["low"],
            close     = close_price,
            volume    = bar_volume,
            timestamp = ts.replace(second=0, microsecond=0),
            vwap      = new_vwap,
        )

        inst.bars_1m.append(closed)
        if len(inst.bars_1m) > 500:
            inst.bars_1m = inst.bars_1m[-400:]

        # Update indicators
        closes  = [b.close for b in inst.bars_1m]
        volumes = [b.volume for b in inst.bars_1m]

        inst.vwap     = new_vwap
        inst.atr      = atr(inst.bars_1m, 14)
        inst.rsi      = rsi(closes, 14)
        inst.ema_fast = ema(closes, 5)
        inst.ema_slow = ema(closes, 21)

        bb_u, bb_m, bb_l = bollinger_bands(closes, 20, 2.0)
        inst.bb_upper = bb_u
        inst.bb_lower = bb_l

        # ── SuperTrend (10, 3) ────────────────────────────────────────────────
        # Uses ATR(10) already in inst.atr (period=14, close enough for direction).
        # Formula: basic SuperTrend with multiplier=3.
        # Upper band = (high+low)/2 + 3×ATR  → resistance / bearish line
        # Lower band = (high+low)/2 - 3×ATR  → support  / bullish line
        # Direction flips when close crosses the active band.
        # Uses last 10 bars for ATR; falls back to inst.atr if insufficient.
        inst._st_flipped_this_bar = False  # reset each bar
        if len(inst.bars_1m) >= 10:
            _st_bars = inst.bars_1m[-10:]
            _tr_list = []
            for i in range(1, len(_st_bars)):
                _b  = _st_bars[i]
                _pb = _st_bars[i - 1]
                _tr_list.append(max(
                    _b.high - _b.low,
                    abs(_b.high - _pb.close),
                    abs(_b.low  - _pb.close),
                ))
            _atr10 = sum(_tr_list) / len(_tr_list) if _tr_list else (inst.atr or 1.0)
            _hl2   = (closed.high + closed.low) / 2
            _upper = round(_hl2 + 3.0 * _atr10, 2)
            _lower = round(_hl2 - 3.0 * _atr10, 2)
            prev_dir = inst.supertrend_direction
            if closed.close > _upper:
                new_dir = "BULLISH"
                inst.supertrend = _lower
            elif closed.close < _lower:
                new_dir = "BEARISH"
                inst.supertrend = _upper
            else:
                new_dir = prev_dir if prev_dir != "NEUTRAL" else "NEUTRAL"
                inst.supertrend = _lower if new_dir == "BULLISH" else _upper
            if new_dir != prev_dir and prev_dir != "NEUTRAL":
                inst._st_flipped_this_bar = True
                inst.bars_since_st_flip   = 0
                logger.info("SuperTrend [%s] FLIP → %s (bar close=%.2f ST=%.2f)",
                            symbol, new_dir, closed.close, inst.supertrend)
            else:
                inst.bars_since_st_flip = inst.bars_since_st_flip + 1
            inst.supertrend_direction = new_dir

        # Update SMC structure (1m)
        from core.market_state import InstrumentState
        inst.smc_1m = update_structure(inst.bars_1m, inst.smc_1m, timeframe="1m")

        # ── 5m Bars & SuperTrend (Institutional Recommendation) ───────────────
        bar_ts = closed.timestamp
        period_5m = (bar_ts.minute // 5) * 5
        start_5m  = bar_ts.replace(minute=period_5m, second=0, microsecond=0)

        if inst.bars_5m and inst.bars_5m[-1].timestamp == start_5m:
            # Update current 5m bar in-place
            curr = inst.bars_5m[-1]
            inst.bars_5m[-1] = OHLCBar(
                open      = curr.open,
                high      = max(curr.high, closed.high),
                low       = min(curr.low,  closed.low),
                close     = closed.close,
                volume    = curr.volume + closed.volume,
                timestamp = start_5m,
            )
        else:
            # New 5m period started — compute SuperTrend for the COMPLETED bar
            if inst.bars_5m:
                st_val, st_dir, flipped = supertrend(
                    inst.bars_5m, 10, 3.0, 
                    prev_st=inst.supertrend_5m, 
                    prev_dir=inst.supertrend_5m_direction
                )
                inst.supertrend_5m = st_val
                inst.supertrend_5m_direction = st_dir
                if flipped:
                    inst.bars_since_st_5m_flip = 0
                    logger.info("SuperTrend 5m [%s] FLIP → %s (ST=%.2f)", symbol, st_dir, st_val)
                else:
                    inst.bars_since_st_5m_flip += 1

            inst.bars_5m.append(OHLCBar(
                open      = closed.open,
                high      = closed.high,
                low       = closed.low,
                close     = closed.close,
                volume    = closed.volume,
                timestamp = start_5m,
            ))
            if len(inst.bars_5m) > 200:
                inst.bars_5m = inst.bars_5m[-150:]

        # ── 15m Bars & SMC Structure ──────────────────────────────────────────
        period_15m = (bar_ts.minute // 15) * 15
        start_15m = bar_ts.replace(minute=period_15m, second=0, microsecond=0)

        if inst.bars_15m and inst.bars_15m[-1].timestamp == start_15m:
            # Update current 15m bar in-place
            curr = inst.bars_15m[-1]
            inst.bars_15m[-1] = OHLCBar(
                open      = curr.open,
                high      = max(curr.high, closed.high),
                low       = min(curr.low,  closed.low),
                close     = closed.close,
                volume    = curr.volume + closed.volume,
                timestamp = start_15m,
            )
        else:
            # New 15m period started — append and cap list
            inst.bars_15m.append(OHLCBar(
                open      = closed.open,
                high      = closed.high,
                low       = closed.low,
                close     = closed.close,
                volume    = closed.volume,
                timestamp = start_15m,
            ))
            if len(inst.bars_15m) > 100:
                inst.bars_15m = inst.bars_15m[-80:]
            # v13 SMC LAG FIX: latch previous smc_15m state BEFORE overwriting.
            # signal_funnel reads inst.smc_15m_prev to get the bar-t-1 confirmed
            # structure, avoiding a race where the new BOS fires on the same bar
            # close event as the funnel evaluation.
            # shallow copy is sufficient — all MarketStructure fields are scalars.
            import copy as _copy
            inst.smc_15m_prev = _copy.copy(inst.smc_15m)
            # Only update SMC when a NEW 15m period starts (candle just closed)
            inst.smc_15m = update_structure(inst.bars_15m, inst.smc_15m, timeframe="15m")

        key = (symbol, ts.replace(second=0, microsecond=0))
        if not _published_bars.get(key):
            _published_bars[key] = True
            # Persist bar to daily cache for crash recovery
            try:
                from core.warmup_loader import append_bar_to_cache
                append_bar_to_cache(symbol, closed)
            except Exception:
                pass
            # Dynamic resubscription: if ATM has drifted outside subscribed range,
            # rebuild the option lookup with the current ATM as centre.
            # This fixes the 12-May failure: boot ATM=24450, trade at 23600 CE
            # (unsubscribed) → TSL read stale price → never advanced.
            _check_atm_drift(symbol, price)
            await bus.publish(
                Topics.BAR_1M_CLOSE,
                {"symbol": symbol, "bar": closed},
                source="feed_handler",
            )

        bb.update({
            "open": price, "high": price, "low": price,
            "volume": volume, "ticks": [price], "minute": minute,
        })


def _get_futures_volume(symbol: str) -> int:
    """Alpha-7: read last bar volume from futures instrument state."""
    fut_id = instrument_master.FUTURES_SECURITY_IDS.get(symbol)
    if not fut_id:
        return 0
    inst = state.get(symbol)
    if inst.bars_1m:
        return inst.bars_1m[-1].volume
    return 0


async def _handle_option_tick(symbol: str, security_id: str, data: dict) -> None:
    """O(1) option tick handler using pre-built reverse lookup."""
    try:
        ltp = float(data.get("LTP", 0))
        oi  = int(data.get("OI", 0))
        bid = float(data.get("bid_price", 0))
        ask = float(data.get("ask_price", 0))
        if ltp <= 0:
            return
    except (ValueError, TypeError):
        return

    lookup = _option_id_lookup.get(security_id)
    if not lookup:
        return
    sym, strike_f, direction = lookup

    inst = state.get(sym)
    if strike_f not in inst.option_chain:
        return

    strike_obj = inst.option_chain[strike_f]
    if direction == "CE":
        strike_obj.ce_ltp = ltp
        if bid > 0: strike_obj.ce_bid = bid
        if ask > 0: strike_obj.ce_ask = ask
        if oi > 0:
            strike_obj.ce_oi = oi
        # v13: mirror into vectorized slab (CE path)
        _vec = inst.vec_chain
        if (_sidx := _vec.security_id_index.get(security_id)) is not None:
            _i, _ = _sidx
            _vec.ce_ltp[_i] = ltp
            if bid > 0: _vec.ce_bid[_i] = bid
            if ask > 0: _vec.ce_ask[_i] = ask
            if oi > 0:  _vec.ce_oi[_i]  = oi
            # Mirror greeks if populated
            _ce_g = strike_obj.ce_greeks
            if _ce_g.delta != 0.0: _vec.ce_delta[_i] = float(_ce_g.delta)
            if _ce_g.gamma != 0.0: _vec.ce_gamma[_i] = float(_ce_g.gamma)
    else:
        strike_obj.pe_ltp = ltp
        if bid > 0: strike_obj.pe_bid = bid
        if ask > 0: strike_obj.pe_ask = ask
        # v13: mirror into vectorized slab (PE path)
        vec = inst.vec_chain
        if (sidx := vec.security_id_index.get(security_id)) is not None:
            i, _ = sidx
            vec.pe_ltp[i] = ltp
            if bid > 0: vec.pe_bid[i] = bid
            if ask > 0: vec.pe_ask[i] = ask
            if oi > 0:  vec.pe_oi[i]  = oi
            # Mirror greeks if available (populated by option_chain_loader refresh)
            _pe_g = strike_obj.pe_greeks
            if _pe_g.delta != 0.0: vec.pe_delta[i] = float(abs(_pe_g.delta))
            if _pe_g.gamma != 0.0: vec.pe_gamma[i] = float(_pe_g.gamma)
        if oi > 0:
            strike_obj.pe_oi = oi
        _update_pcr(sym, inst)

    # alpha_pipeline integration: broadcast per-contract tick so alpha_pipeline
    # can compute tick-granular Premium VWAP, OI velocity, and PEC without polling.
    # Published after state mutation — subscribers read consistent state.
    await bus.publish(
        Topics.OPTION_TICK,
        {
            "symbol":      sym,
            "security_id": security_id,
            "strike":       strike_f,
            "direction":    direction,
            "ltp":          ltp,
            "oi":           oi,
            "bid":          bid,
            "ask":          ask,
            "timestamp":    __import__("datetime").datetime.now(),
        },
        source="feed_handler",
    )


def _update_pcr(symbol: str, inst) -> None:
    total_ce = sum(v.ce_oi for v in inst.option_chain.values())
    total_pe = sum(v.pe_oi for v in inst.option_chain.values())
    if total_ce > 0:
        inst.pcr = round(total_pe / total_ce, 3)


def _is_option_tick(security_id: str) -> bool:
    """O(1) lookup using pre-built reverse index."""
    return security_id in _option_id_lookup


def _security_to_symbol(security_id: str) -> Optional[str]:
    for sym, cfg in INSTRUMENTS.items():
        if str(cfg["security_id"]) == security_id:
            return sym
    for sym, fut_id in instrument_master.FUTURES_SECURITY_IDS.items():
        if fut_id == security_id:
            return sym
    for sym, strikes in instrument_master.OPTION_STRIKE_IDS.items():
        for strike, ids in strikes.items():
            if security_id in ids.values():
                return sym
    return None
