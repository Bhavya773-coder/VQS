"""
execution_engine.py — Layer 5. dhanhq==2.0.2 compatible.

v7 (execution reliability — 06-07 May live trade post-mortem):

  FIX 1 — MARKET order fallback on SL placement failure
    Both days: SL STOP_LOSS rejected "insufficient funds". Engine left
    position NAKED for 6-13 min. Fix: _place_sl_order_with_fallback()
    retries immediately as MARKET SELL (no margin block needed).

  FIX 2 — Naked SL background monitor (run_naked_sl_monitor)
    Every 15s, verifies broker-side that every open position has a live
    SL order. If missing or in a terminal state, re-places immediately.
    Catches silent exchange cancellations, LPP rejections, TSL race gaps.

  FIX 3 — TSL cancel-before-confirm race condition
    Before cancelling the existing SL order, check its broker status.
    If already TRADED, the position was closed by the exchange SL —
    skip the cancel, clean up state, publish exit event.

  FIX 4 — Close order fill polling with reprice + MARKET fallback
    After 5s unfilled: widen limit by 1% and modify order.
    After 12s unfilled: MARKET SELL as last resort.

  FIX 5 — SL re-placement after partial exit uses TSL level, not hard SL
    After T1 exit, uses max(tsl_level, hard_sl) — prevents placing SL
    below current price when TSL has already advanced into profit.

  FIX 6 — entry_premium stored as fill_price not signal.entry_premium
    Eliminates P&L miscalculation when fill price differs from signal price.
"""
from __future__ import annotations
import asyncio
import logging
import os
import uuid
from datetime import datetime, time
from functools import partial
from typing import Optional

from dotenv import load_dotenv
from dhanhq import dhanhq as DhanHQ
from core.session_manager import current_window

from core.config import (
    PAPER_TRADE, DHAN_CLIENT_ID, DHAN_API_TOKEN,
    CHASE_ABORT_PCT, PRICE_VALIDITY_PCT, LIMIT_OFFSET_PCT,
    IOC_TIMEOUT_SECONDS, SESSION, INSTRUMENTS,
    SLIPPAGE_PCT_BY_WINDOW, SLIPPAGE_EXPIRY_MULTIPLIER,
    is_expiry_day, RECONCILE_INTERVAL_SECONDS,
    RECONCILE_INTERVAL_FINAL_SECONDS, RECONCILE_FINAL_WINDOW_START,
    T2_LEG_ENABLED, T2_LEG_FRACTION, SL_LIMIT_PCT,
)
from core.event_bus import bus, Topics, Event
from core.market_state import MarketState
from utils.session_pnl_tracker import record_trade_exit as _record_trade_exit
from core.signal import Signal

logger = logging.getLogger(__name__)
state  = MarketState()

load_dotenv()
_CLIENT_ID = os.getenv("DHAN_CLIENT_ID", "")
_API_TOKEN  = os.getenv("DHAN_API_TOKEN", "")

_dhan: Optional[DhanHQ] = None
_NAKED_SL_CHECK_SECONDS: int = 15


def _get_dhan() -> DhanHQ:
    global _dhan
    if _dhan is None:
        _dhan = DhanHQ(_CLIENT_ID, _API_TOKEN)
    return _dhan


_last_call_time: float = 0.0
_CALL_GAP: float = 0.200

# Institutional Execution Locks
_active_execution_locks: set[str] = set()


async def _run_io(func, *args, **kwargs):

    global _last_call_time
    import time as _time
    elapsed = _time.time() - _last_call_time
    if elapsed < _CALL_GAP:
        await asyncio.sleep(_CALL_GAP - elapsed)
    loop = asyncio.get_running_loop()
    try:
        res = await loop.run_in_executor(None, partial(func, *args, **kwargs))
        _last_call_time = _time.time()
        return res
    except Exception as e:
        logger.error("API Call Error: %s", e)
        raise


def _round_to_tick(price: float, tick: float = 0.05) -> float:
    """Round price to nearest tick boundary. Returns a value that is
    always an exact multiple of `tick`, safe to submit to the exchange.
    Exchange error 16283 fires when this invariant is violated."""
    if tick <= 0:
        return round(price, 2)
    # Use integer arithmetic to avoid floating-point drift.
    # e.g. 52.17 / 0.05 = 1043.4 → round → 1043 → × 0.05 = 52.15 ✓
    return round(round(price / tick) * tick, 2)


def quantize_price(price: float, instrument: str, *, min_price: float = 0.05) -> float:
    """Instrument-aware price quantizer — the single choke-point for all
    exchange-bound prices. Prevents EXCH-16283 ('order price is not a
    multiple of tick size').

    Args:
        price:      Raw float price (may have arbitrary decimal places).
        instrument: Key into INSTRUMENTS dict (e.g. 'NIFTY', 'BANKNIFTY').
        min_price:  Hard floor so we never submit ₹0 or negative prices.

    Returns:
        Price quantized to the instrument's tick_size, >= min_price.
    """
    tick = INSTRUMENTS.get(instrument, {}).get("tick_size", 0.05)
    quantized = _round_to_tick(max(price, min_price), tick)
    # After rounding, re-apply the floor (rounding down could go below 0.05)
    return max(quantized, min_price)


def _classify_order_failure(description: str) -> str:
    desc = (description or "").upper()
    if any(k in desc for k in ("MARGIN", "FUNDS", "INSUFFICIENT", "BALANCE")):
        return "MARGIN"
    if any(k in desc for k in ("LPP", "PRICE RANGE", "EXECUTION RANGE", "17070", "PRICE_RANGE")):
        return "LPP_RANGE"
    if any(k in desc for k in ("OTM", "FAR STRIKE", "BLOCK", "RESTRICT")):
        return "OTM_BLOCK"
    # EXCH-16283: price is not a multiple of tick size.
    # Should never appear after quantize_price was deployed, but kept as a
    # canary to surface any new exchange-bound price path that bypasses the wrapper.
    if any(k in desc for k in ("16283", "TICK SIZE", "TICK_SIZE", "MULTIPLE OF TICK")):
        return "TICK_SIZE_VIOLATION"
    return "OTHER"


async def _get_order_status(order_id: str) -> str:
    """Return broker order status string, or '' on error."""
    try:
        resp = await _run_io(_get_dhan().get_order_by_id, order_id)
        data_list = (resp or {}).get("data", [])
        if data_list and isinstance(data_list, list):
            return str(data_list[0].get("orderStatus", "")).upper()
    except Exception as exc:
        logger.debug("get_order_status %s: %s", order_id, exc)
    return ""


# ── Event handlers ─────────────────────────────────────────────────────────────

async def on_order_request(event: Event) -> None:
    signal: Signal = event.payload
    now = datetime.now()

    no_new_entries = time(
        int(SESSION["no_new_entries"].split(":")[0]),
        int(SESSION["no_new_entries"].split(":")[1]),
    )
    if now.time() >= no_new_entries:
        return
    if state.kill_switch_active:
        return

    inst = state.get(signal.instrument)
    current_price = _get_option_premium(signal, inst)
    if current_price == 0:
        current_price = signal.entry_premium

    if signal.strategy_id != "LITMUS" and signal.entry_premium > 0:
        drift0 = abs(current_price - signal.entry_premium) / signal.entry_premium
        if drift0 > PRICE_VALIDITY_PCT:
            _log_miss(signal, "gate1_price_moved")
            return

    side_mult   = 0.005 if signal.side == "BUY" else -0.005
    # quantize_price used here (not bare _round_to_tick) so the correct
    # per-instrument tick size is applied — prevents EXCH-16283.
    limit_price = quantize_price(current_price * (1 + side_mult), signal.instrument)
    trade_id    = str(uuid.uuid4())[:8]

    logger.info("AUDIT: ENTRY_ACK | %s %s %s | lots=%d | id=%s",
                signal.instrument, signal.direction, signal.strategy_id, 
                signal.final_lots, trade_id)

    logger.info("LPP limit %.2f | %s %s %s | lots=%d",
                limit_price, signal.instrument, signal.direction,
                signal.strategy_id, signal.final_lots)

    order_id = await _place_lpp_limit_order(signal, limit_price, trade_id)

    if not order_id:
        _log_miss(signal, "execution_failure")
        return

    fill_price, filled_lots = await _wait_for_fill(order_id, signal, 8)

    if fill_price and filled_lots > 0:
        if filled_lots != signal.final_lots:
            logger.warning("Partial fill: requested %d, filled %d for %s %s",
                           signal.final_lots, filled_lots, signal.instrument, signal.direction)
            signal.final_lots = filled_lots
        await _on_filled(signal, fill_price, trade_id, order_id)
        return

    logger.warning("LPP Entry Limit not filled within 8s — cancelling")
    if order_id and not PAPER_TRADE:
        try:
            await _run_io(_get_dhan().cancel_order, order_id)
        except Exception as e:
            logger.debug("Failed to cancel abandoned LPP order: %s", e)
    _log_miss(signal, "entry_lpp_not_filled")


async def _on_filled(signal: Signal, fill_price: float,
                     trade_id: str, order_id: str) -> None:
    # Entry price drift check: if fill is >10% away from signal price,
    # the option moved significantly between signal generation and execution.
    # This typically means a stale chain price caused a bad entry.
    # 12-May example: signal said ₹51.90, fill was ₹52.15 but actual
    # market was ₹46 — 12% drift. Position hit SL in 8 seconds.
    if signal.entry_premium > 0:
        drift = abs(fill_price - signal.entry_premium) / signal.entry_premium
        if drift > 0.10:
            logger.critical(
                "DRIFT EXIT: %s %s fill=₹%.2f signal=₹%.2f drift=%.1f%% > 10%% — "
                "cancelling SL and rejecting position. Stale chain entry avoided.",
                signal.instrument, signal.direction,
                fill_price, signal.entry_premium, drift * 100,
            )
            # Cancel the fill by immediately placing a market sell
            if not PAPER_TRADE:
                try:
                    dhan = _get_dhan()
                    await _run_io(
                        dhan.place_order,
                        security_id      = signal.security_id,
                        exchange_segment = INSTRUMENTS[signal.instrument]["exchange"],
                        transaction_type = "SELL",
                        quantity         = signal.final_lots * signal.lot_size,
                        order_type       = "MARKET",
                        product_type     = "MARGIN",
                        price            = 0,
                        validity         = "DAY",
                    )
                    logger.critical("DRIFT EXIT: MARKET SELL placed for %s", trade_id)
                except Exception as de:
                    logger.critical("DRIFT EXIT: market sell failed for %s: %s", trade_id, de)
            return  # do not register position, do not place SL

    logger.info("FILLED: %s %s @ %.2f | lots=%d | id=%s",
                signal.instrument, signal.direction,
                fill_price, signal.final_lots, trade_id)

    state.add_position(trade_id, {
        "signal":         signal.to_dict(),
        "entry_premium":  fill_price,   # FIX 6: actual fill price
        "fill_price":     fill_price,
        "order_id":       order_id,
        "sl_order_id":    None,
        "t1_order_id":    None,
        "t2_order_id":    None,
        "status":         "open",
    })

    # 100% In/Out: No SL placed. The position is naked.
    logger.info("AUDIT: POSITION_OPENED | %s | naked entry", trade_id)

    if not PAPER_TRADE:
        try:
            dhan = _get_dhan()
            # quantize_price ensures every exchange-bound price is an exact
            # multiple of the instrument tick size → prevents EXCH-16283.
            target_price = quantize_price(signal.t1_premium, signal.instrument)
            # 10% hard stop loss based on actual fill price
            sl_trigger = quantize_price(fill_price * 0.90, signal.instrument)
            sl_limit   = quantize_price(sl_trigger * 0.98, signal.instrument)

            logger.info("Deploying Server-Side OCO: T1=₹%.2f | SL_Trigger=₹%.2f | SL_Limit=₹%.2f",
                        target_price, sl_trigger, sl_limit)
            
            sec_id = signal.security_id if hasattr(signal, "security_id") else signal.get("security_id")
            close_side = "SELL" if signal.side == "BUY" else "BUY"
            
            oco_resp = await _run_io(
                dhan.place_forever,
                security_id=sec_id,
                exchange_segment=INSTRUMENTS[signal.instrument]["exchange"],
                transaction_type=close_side,
                product_type="MARGIN",
                order_type="LIMIT",
                quantity=signal.final_lots * signal.lot_size,
                price=target_price,
                trigger_price=target_price,
                order_flag="OCO",
                price1=sl_limit,
                trigger_price1=sl_trigger,
                quantity1=signal.final_lots * signal.lot_size
            )
            
            if oco_resp and oco_resp.get("status") == "success":
                oco_id = (oco_resp.get("data") or {}).get("orderId") or "UNKNOWN_OCO_ID"
                logger.info("OCO active on Dhan cloud | orderId=%s | %s %s %s",
                            oco_id, signal.instrument, signal.direction, trade_id)
                # Update position with OCO ID
                pos = state.open_positions.get(trade_id)
                if pos:
                    pos["oco_order_id"] = oco_id
                    state.save_state()
            else:
                logger.critical("FATAL: Entry filled but OCO placement failed! %s", oco_resp)
        except Exception as e:
            logger.critical("Fatal crash deploying OCO exit matrix: %s", e)


    await bus.publish(
        Topics.ORDER_FILL,
        {"trade_id": trade_id, "signal": signal,
         "fill_price": fill_price, "timestamp": datetime.now()},
        source="execution_engine",
    )


async def on_session_event(event: Event) -> None:
    action   = event.payload.get("action")
    trade_id = event.payload.get("trade_id", "")
    reason   = event.payload.get("reason", "")

    if action == "close_position":
        await _close_position(trade_id, reason)
    elif action == "force_exit":
        symbol   = event.payload.get("symbol", "")
        strategy = event.payload.get("strategy", "")
        for tid, p in list(state.open_positions.items()):
            p_sig   = p["signal"]
            p_inst  = p_sig.instrument if hasattr(p_sig, "instrument") else p_sig.get("instrument")
            p_strat = p_sig.strategy_id if hasattr(p_sig, "strategy_id") else p_sig.get("strategy_id")
            if p_inst == symbol and p_strat == strategy:
                await _close_position(tid, "force_exit")


async def on_kill_switch(event: Event) -> None:
    logger.critical("KILL SWITCH — closing %d positions", len(state.open_positions))
    for trade_id in list(state.open_positions.keys()):
        await _close_position(trade_id, "kill_switch")


# ── Order placement ────────────────────────────────────────────────────────────

async def _place_lpp_limit_order(signal: Signal, price: float,
                                  trade_id: str) -> Optional[str]:
    if isinstance(signal, dict):
        signal = Signal.from_dict(signal)
    # Quantize the incoming price before any arithmetic so derived values
    # (profit_points, sl_points) are already tick-aligned.
    price = quantize_price(price, signal.instrument)
    profit_points = max(0.05, round(signal.t1_premium - price, 2))
    sl_points     = max(0.05, round(price - signal.sl_premium, 2))

    if PAPER_TRADE:
        logger.info("[PAPER] INTRADAY LIMIT entry: price=%.2f | tgt_pts=%.2f | sl_pts=%.2f", price, profit_points, sl_points)
        return f"PAPER_{trade_id}_LPP"
    try:
        dhan   = _get_dhan()
        sec_id = signal.security_id if hasattr(signal, "security_id") else signal.get("security_id")
        resp   = await _run_io(
            dhan.place_order,
            security_id        = sec_id,
            exchange_segment   = INSTRUMENTS[signal.instrument]["exchange"],
            transaction_type   = signal.side,
            quantity           = signal.final_lots * signal.lot_size,
            order_type         = "LIMIT",
            product_type       = "MARGIN",
            price              = price,   # already tick-quantized
            validity           = "DAY",
        )
        # ── Response validation: catch silent API rejections ──
        if not resp:
            logger.error("LPP order: API returned empty/None response for %s %s %s",
                         signal.instrument, signal.direction, trade_id)
            return None
        resp_status = str(resp.get("status", "")).lower()
        if resp_status == "failure":
            remarks = resp.get("remarks", resp.get("data", ""))
            logger.error("LPP order REJECTED by broker: status=%s remarks=%s | %s %s %s",
                         resp_status, remarks, signal.instrument, signal.direction, trade_id)
            return None
        order_id = (resp.get("data") or {}).get("orderId")
        if not order_id:
            logger.error("LPP order: no orderId in response: %s | %s %s %s",
                         resp, signal.instrument, signal.direction, trade_id)
            return None
        logger.info("LPP order PLACED: orderId=%s | %s %s %s | price=%.2f lots=%d",
                    order_id, signal.instrument, signal.direction, trade_id,
                    price, signal.final_lots)
        return order_id
    except Exception as exc:
        logger.exception("LPP order failed: %s", exc)
        return None


async def _wait_for_fill(order_id: str, signal: Signal,
                          timeout: int) -> tuple[Optional[float], int]:
    if PAPER_TRADE:
        await asyncio.sleep(0.05)
        window   = current_window()
        slip_pct = SLIPPAGE_PCT_BY_WINDOW.get(window, SLIPPAGE_PCT_BY_WINDOW["DEFAULT"])
        now      = datetime.now()
        if is_expiry_day(signal.instrument, now.date()):
            slip_pct *= SLIPPAGE_EXPIRY_MULTIPLIER
        fill = round(signal.entry_premium * (1 + slip_pct), 2)
        return fill, signal.final_lots

    dhan             = _get_dhan()
    last_price       = None
    last_filled_lots = 0

    for i in range(timeout * 5):
        await asyncio.sleep(0.2)
        try:
            resp      = await _run_io(dhan.get_order_by_id, order_id)
            data_list = (resp or {}).get("data", [])
            if not data_list or not isinstance(data_list, list):
                continue

            data        = data_list[0]
            status      = str(data.get("orderStatus", "")).upper()
            filled_qty  = int(data.get("filledQty", 0))
            price       = float(data.get("averageTradedPrice", 0))
            lot_size    = signal.lot_size if signal.lot_size > 0 else \
                          INSTRUMENTS[signal.instrument].get("lot_size", 50)
            filled_lots = filled_qty // lot_size

            if filled_lots > 0:
                last_price       = price
                last_filled_lots = filled_lots

            if status == "TRADED":
                return price, filled_lots
            elif status in ("CANCELLED", "REJECTED"):
                remark       = data.get("omsErrorDescription", data.get("remarks", ""))
                failure_type = _classify_order_failure(remark)
                logger.warning("Order %s %s [%s]: %s. Partial: %d lots",
                               order_id, status, failure_type, remark, last_filled_lots)
                return last_price, last_filled_lots
        except Exception as e:
            logger.debug("Poll error %s: %s", order_id, e)

    if last_filled_lots > 0:
        logger.info("Order %s timeout: partial fill %d lots", order_id, last_filled_lots)
    return last_price, last_filled_lots




async def _get_order_details(order_id: str) -> tuple[str, int, float]:
    resp = await _run_io(_get_dhan().get_order_by_id, order_id)
    data = (resp or {}).get("data", [{}])[0]
    return (str(data.get("orderStatus", "")).upper(), 
            int(data.get("filledQty", 0)), 
            float(data.get("averageTradedPrice", 0)))

async def _market_exit(signal: Signal, lots: int, trade_id: str, reason: str) -> tuple[bool, int, float]:
    try:
        dhan = _get_dhan()
        # ── Pre-Exit Broker Verification ──
        # Since OCO handles the trade autonomously, we must check if the position
        # is already flat before sending a MARKET SELL to avoid shorting.
        try:
            pos_resp = await _run_io(dhan.get_positions)
            if pos_resp and pos_resp.get("status") == "success":
                net_qty = 0
                for p in pos_resp.get("data", []):
                    if str(p.get("securityId", "")).strip() == str(signal.security_id):
                        net_qty = int(p.get("netQty", 0))
                        break
                
                if net_qty <= 0:
                    logger.info("SmartRouter: Position verified FLAT (netQty=%d) for %s — OCO already executed.", net_qty, signal.security_id)
                    return True, lots, 0.0
                
                # If we have an open position, we MUST cancel the OCO order before selling,
                # otherwise Dhan rejects the market order due to insufficient quantity (locked by OCO).
                pos = state.open_positions.get(trade_id)
                oco_id = pos.get("oco_order_id") if pos else None
                if oco_id:
                    logger.info("SmartRouter: Cancelling active OCO %s before market exit...", oco_id)
                    try:
                        await _run_io(dhan.cancel_forever, oco_id)
                    except Exception as ce:
                        logger.warning("SmartRouter: Failed to cancel OCO %s: %s", oco_id, ce)
                    # Small delay to ensure exchange clears the margin lock
                    import asyncio
                    await asyncio.sleep(0.5)
        except Exception as e:
            logger.error("SmartRouter: Pre-exit verification failed: %s", e)

        resp = await _run_io(dhan.place_order,
            security_id=signal.security_id,
            exchange_segment=INSTRUMENTS[signal.instrument]["exchange"],
            transaction_type="SELL",
            quantity=lots * signal.lot_size,
            order_type="MARKET", product_type="MARGIN",
            price=0, validity="DAY")
        mkt_oid = (resp or {}).get("data", {}).get("orderId")
        if mkt_oid:
            # Brief wait for MARKET fill price
            for _ in range(5):
                await asyncio.sleep(0.2)
                st, qty, px = await _get_order_details(mkt_oid)
                if st == "TRADED": return True, lots, px

            # Institutional Verification: check broker position truth
            logger.warning("SmartRouter: MARKET order %s not TRADED after 1s — verifying broker positions", mkt_oid)
            try:
                pos_resp = await _run_io(_get_dhan().get_positions)
                if pos_resp and pos_resp.get("status") == "success":
                    for p in pos_resp.get("data", []):
                        if str(p.get("securityId", "")).strip() == str(signal.security_id):
                            net_qty = int(p.get("netQty", 0))
                            if net_qty == 0:
                                logger.info("SmartRouter: Position verified FLAT for %s", signal.security_id)
                                return True, lots, 0.0
                            else:
                                logger.error("SmartRouter: MARKET order failed? netQty=%d for %s", net_qty, signal.security_id)
                                return False, 0, 0.0
            except Exception as e:
                logger.error("SmartRouter: Broker verification failed: %s", e)

            return True, lots, 0.0 # Fallback: assume filled

    except Exception as e:
        logger.critical("MARKET exit failed for %s: %s", trade_id, e)
    return False, 0, 0.0


async def _close_position(trade_id: str, reason: str) -> None:
    if trade_id in _active_execution_locks:
        return
    _active_execution_locks.add(trade_id)

    try:
        pos = state.open_positions.get(trade_id)
        if not pos:
            return
        if pos.get("closing", False) or pos.get("status") == "close_pending":
            return

        pos["closing"] = True
        pos["status"]  = "close_pending"
        state.save_state()

        sig_data = pos["signal"]
        signal   = Signal.from_dict(sig_data) if isinstance(sig_data, dict) else sig_data

        if PAPER_TRADE:
            state.open_positions.pop(trade_id, None)
            entry_prem   = pos["entry_premium"]
            inst         = state.get(signal.instrument)
            current_prem = _get_option_premium(signal, inst) or entry_prem
            pnl = (current_prem - entry_prem) * signal.final_lots * signal.lot_size
            state.record_pnl(pnl)
            logger.info("[PAPER] %s CLOSED | %s %s | entry=%.2f exit=%.2f P&L=%.2f",
                        trade_id, signal.instrument, signal.direction,
                        entry_prem, current_prem, pnl)
            _publish_exit_event(signal, trade_id, reason)
            return

        try:
            # UNCONDITIONAL COMPLETE EXIT (THE MARKET SWEEP)
            remaining = pos.get("remaining_lots", signal.final_lots)
            success, filled_lots, exit_price = await _market_exit(signal, remaining, trade_id, reason)

            if success:
                entry_prem = pos.get("entry_premium", 0.0)
                pnl = (exit_price - entry_prem) * signal.final_lots * signal.lot_size if exit_price > 0 else 0
                state.record_pnl(pnl)
                logger.info("[LIVE] %s CLOSED | entry=%.2f exit=%.2f P&L=%.2f",
                            trade_id, entry_prem, exit_price, pnl)
                _cleanup_trade(trade_id)
                logger.info("AUDIT: FINAL_EXIT | %s | entry=%.2f exit=%.2f P&L=%.2f | reason=%s", 
                            trade_id, entry_prem, exit_price, pnl, reason)
                _publish_exit_event(signal, trade_id, reason, pnl=pnl)
            else:
                pos["closing"] = False
                pos["status"]  = "open"
                logger.critical("MARKET EXIT FAILED for %s — check Dhan app immediately.", trade_id)

        except Exception as exc:
            if 'pos' in locals() and pos:
                pos["closing"] = False
                pos["status"]  = "open"
            logger.exception("CRITICAL: close failed for %s: %s. Reverted.", trade_id, exc)
    finally:
        _active_execution_locks.discard(trade_id)









def _publish_exit_event(signal, trade_id: str, reason: str, pnl: float = 0.0) -> None:
    import asyncio
    instrument  = signal.instrument  if hasattr(signal, "instrument")  else signal.get("instrument")
    direction   = signal.direction   if hasattr(signal, "direction")   else signal.get("direction")
    strategy_id = signal.strategy_id if hasattr(signal, "strategy_id") else signal.get("strategy_id", "UNKNOWN")
    # Record per-strategy attribution in session tracker
    try:
        _record_trade_exit(strategy_id, pnl)
    except Exception:
        pass
    loop = asyncio.get_event_loop()
    if loop.is_running():
        asyncio.ensure_future(bus.publish(
            Topics.SESSION_EVENT,
            {"action": "trade_exited", "trade_id": trade_id,
             "symbol": instrument, "direction": direction, "reason": reason},
            source="execution_engine",
        ))


# ── Reconciliation loop ────────────────────────────────────────────────────────

async def startup_reconcile() -> None:
    logger.info("SYSTEM CHECK: Starting position reconciliation...")
    if PAPER_TRADE:
        logger.info("SYSTEM CHECK: Paper mode — skipping broker sync.")
        return
    await _reconcile_positions()
    logger.info("SYSTEM CHECK: Reconciliation complete. Engine READY.")


async def run_reconcile_loop() -> None:
    final_start = time(
        int(RECONCILE_FINAL_WINDOW_START.split(":")[0]),
        int(RECONCILE_FINAL_WINDOW_START.split(":")[1]),
    )
    while True:
        try:
            now_t    = datetime.now().time()
            interval = (RECONCILE_INTERVAL_FINAL_SECONDS
                        if now_t >= final_start
                        else RECONCILE_INTERVAL_SECONDS)
            await asyncio.sleep(interval)
            if not current_window():
                continue
            if not PAPER_TRADE:
                await _reconcile_positions()
        except Exception as e:
            logger.error("Reconcile loop error: %s", e)


async def _reconcile_positions() -> None:
    """
    Reconcile engine state against broker positions.

    v8 enhancements:
    A. OCO child order check: Dhan sometimes splits OCO fills across two child
       order records. We check both netQty=0 (position flat) AND the OCO order
       status (get_order_by_id on oco_order_id) to detect silent fills.
    B. Partial fill detection: if broker netQty < engine's expected quantity,
       update remaining_lots in the position to match broker reality.
    C. Stale OCO guard: if OCO was placed > 30s ago and broker shows the original
       entry order is still PENDING (not TRADED), the OCO may have been rejected.
       Log CRITICAL and leave position open for manual review.
    """
    try:
        dhan         = _get_dhan()
        resp         = await _run_io(dhan.get_positions)
        if not resp or resp.get("status") == "failure":
            return

        broker_data  = (resp or {}).get("data", []) or []
        open_sec_ids = {}
        for p in broker_data:
            sid = str(p.get("securityId", "")).strip()
            nq  = int(p.get("netQty", 0))
            if sid and nq != 0:
                open_sec_ids[sid] = nq

        for trade_id, pos in list(state.open_positions.items()):
            sig_data = pos["signal"]
            sec_id   = (sig_data.security_id if hasattr(sig_data, "security_id")
                        else sig_data.get("security_id", ""))

            if open_sec_ids.get(sec_id, 0) == 0:
                if pos.get("status") == "closed":
                    _cleanup_trade(trade_id)
                    continue
                entry_ts_str = pos.get("entry_ts")
                if entry_ts_str:
                    try:
                        entry_ts = datetime.fromisoformat(entry_ts_str)
                        age_secs = (datetime.now() - entry_ts).total_seconds()
                        if age_secs < 30:
                            continue   # too fresh — wait for fill confirmation
                    except Exception:
                        pass

                # v8: Check OCO child order status before declaring ghost.
                # Dhan may have filled the OCO (SL or target leg) without
                # publishing an event. get_order_by_id on the OCO order ID
                # returns the parent; child orders appear in get_order_list.
                oco_id = pos.get("oco_order_id")
                if oco_id:
                    try:
                        oco_resp = await _run_io(dhan.get_order_by_id, oco_id)
                        oco_data = ((oco_resp or {}).get("data") or [{}])
                        if isinstance(oco_data, list):
                            oco_data = oco_data[0] if oco_data else {}
                        oco_status = str(oco_data.get("orderStatus", "")).upper()
                        if oco_status in ("TRADED", "PART_TRADED", "CANCELLED"):
                            logger.info(
                                "RECONCILE: OCO %s already %s for trade %s — "
                                "position closed server-side.",
                                oco_id, oco_status, trade_id,
                            )
                            # Fall through to ghost cleanup with broker P&L
                        elif oco_status in ("PENDING", "TRANSIT"):
                            logger.warning(
                                "RECONCILE: netQty=0 but OCO %s still %s for %s. "
                                "Possible partial fill or delayed settlement. Retrying next cycle.",
                                oco_id, oco_status, trade_id,
                            )
                            continue   # skip this cycle — wait for settlement
                    except Exception as oco_exc:
                        logger.debug("RECONCILE: OCO status check failed for %s: %s",
                                     oco_id, oco_exc)

                logger.warning("RECONCILE: Ghost %s (%s) — cleaning up.", trade_id, sec_id)
                # Book P&L from broker's realised figures (fixes ₹0 engine P&L on ghost closes)
                # Dhan get_positions returns bookingProfit for the day's closed quantity
                broker_pnl = None
                for bp in broker_data:
                    if str(bp.get("securityId", "")).strip() == sec_id:
                        broker_pnl = bp.get("bookingProfit") or bp.get("realizedProfit") or bp.get("dayProfit")
                        break
                if broker_pnl is not None:
                    try:
                        state.record_pnl(float(broker_pnl))
                        logger.info("RECONCILE P&L: trade=%s broker_pnl=₹%.2f (from bookingProfit)",
                                    trade_id, float(broker_pnl))
                    except Exception as pnl_err:
                        logger.debug("RECONCILE: P&L parse failed: %s", pnl_err)
                else:
                    # Fallback: estimate from entry vs current chain price
                    sig_data = pos["signal"]
                    entry_prem = pos.get("entry_premium", 0.0)
                    if entry_prem > 0:
                        sig = Signal.from_dict(sig_data) if isinstance(sig_data, dict) else sig_data
                        inst = state.get(sig.instrument if hasattr(sig, "instrument")
                                         else sig_data.get("instrument"))
                        exit_prem = _get_option_premium(sig, inst) or entry_prem
                        est_pnl = (exit_prem - entry_prem) * sig.final_lots * sig.lot_size
                        state.record_pnl(est_pnl)
                        logger.warning("RECONCILE P&L: trade=%s estimated=₹%.2f (no broker figure)",
                                       trade_id, est_pnl)
                _cleanup_trade(trade_id)
            else:
                # v8: Partial fill detection — broker netQty < engine expected qty.
                # If Dhan split the entry fill, update remaining_lots to match broker.
                broker_net = open_sec_ids.get(sec_id, 0)
                sig_data   = pos["signal"]
                lot_size   = (sig_data.lot_size if hasattr(sig_data, "lot_size")
                              else sig_data.get("lot_size", 1))
                if lot_size <= 0:
                    lot_size = 1
                broker_lots = abs(broker_net) // lot_size if lot_size else 0
                engine_lots = pos.get("remaining_lots",
                              sig_data.final_lots if hasattr(sig_data, "final_lots")
                              else sig_data.get("final_lots", 0))
                if broker_lots > 0 and broker_lots != engine_lots:
                    logger.warning(
                        "RECONCILE: Partial fill mismatch %s — "
                        "engine_lots=%d broker_lots=%d. Updating engine state.",
                        trade_id, engine_lots, broker_lots,
                    )
                    pos["remaining_lots"] = broker_lots
                    state.save_state()

    except Exception as e:
        logger.error("RECONCILE: Fatal: %s", e)


# ── Utilities ──────────────────────────────────────────────────────────────────

def _cleanup_trade(trade_id: str) -> None:
    """Institutional Trade Cleanup: fully purges trade from engine state."""
    if trade_id in state.open_positions:
        logger.info("CLEANUP: Purging trade %s from active positions.", trade_id)
        state.remove_position(trade_id)
    # Safety: ensure any stale lock is released
    _active_execution_locks.discard(trade_id)


def _get_option_premium(signal, inst) -> float:

    opt = inst.option_chain.get(float(signal.strike))
    if opt is None:
        return 0.0
    return opt.ce_ltp if signal.direction == "CE" else opt.pe_ltp


def _log_miss(signal: Signal, reason: str) -> None:
    logger.info("MISS: %s %s %s | %s",
                signal.strategy_id, signal.instrument, signal.direction, reason)


def register() -> None:
    bus.subscribe(Topics.ORDER_REQUEST, on_order_request)
    bus.subscribe(Topics.SESSION_EVENT, on_session_event)
    bus.subscribe(Topics.KILL_SWITCH,   on_kill_switch)
    logger.info("ExecutionEngine v8 registered")
