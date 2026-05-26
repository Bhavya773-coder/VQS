
import logging
import asyncio
from datetime import datetime
from core.event_bus import bus, Topics, Event
from core.market_state import MarketState
from core.market_data import get_context
from core.signal import Signal
from core import instrument_master

logger = logging.getLogger(__name__)
state = MarketState()

_active_trade_id = None
_fill_event = asyncio.Event()

async def on_order_fill(event: Event) -> None:
    global _active_trade_id
    payload = event.payload
    signal = payload.get("signal")
    if signal and signal.strategy_id == "LITMUS":
        _active_trade_id = payload.get("trade_id")
        logger.info("LITMUS TEST: Trade filled! id=%s symbol=%s side=%s", 
                    _active_trade_id, signal.instrument, signal.side)
        _fill_event.set()

async def run_litmus_test():
    """Forces 1 BUY then 1 SELL to close, for both CE and PE."""
    global _active_trade_id, _fill_event
    logger.info("LITMUS TEST: Scheduled to run in 3 seconds...")
    await asyncio.sleep(3) # Wait for data to load
    
    for symbol in ("NIFTY",): 
        inst = state.get(symbol)
        for i in range(20): # Increased wait for data
            if inst.ltp > 0: break
            if i % 5 == 0:
                logger.info("LITMUS TEST: Waiting for index LTP... (%ds)", i)
            await asyncio.sleep(1)
            
        if not inst.ltp:
            logger.warning("LITMUS TEST: Aborting, no index LTP after 20s.")
            return

        # Wait for option chain to have at least one strike
        for i in range(10):
            if inst.option_chain: break
            if i % 2 == 0:
                logger.info("LITMUS TEST: Waiting for option chain... (%ds)", i)
            await asyncio.sleep(1)

        if not inst.option_chain:
            logger.warning("LITMUS TEST: Aborting, option chain not populated after wait.")
            return

        ctx = get_context(symbol) 

        # --- CE TEST ---
        _fill_event.clear()
        _active_trade_id = None
        await _fire_test_trade(ctx, "CE")
        logger.info("LITMUS TEST: Waiting for CE fill...")
        
        try:
            await asyncio.wait_for(_fill_event.wait(), timeout=15)
            await asyncio.sleep(5)
            logger.info("LITMUS TEST: Closing CE position %s", _active_trade_id)
            await bus.publish(Topics.SESSION_EVENT, {"action": "close_position", "trade_id": _active_trade_id, "reason": "litmus_test"}, source="LITMUS")
        except asyncio.TimeoutError:
            logger.warning("LITMUS TEST: CE fill timed out")

        await asyncio.sleep(5)

        # --- PE TEST ---
        _fill_event.clear()
        _active_trade_id = None
        await _fire_test_trade(ctx, "PE")
        logger.info("LITMUS TEST: Waiting for PE fill...")
        
        try:
            await asyncio.wait_for(_fill_event.wait(), timeout=15)
            await asyncio.sleep(5)
            logger.info("LITMUS TEST: Closing PE position %s", _active_trade_id)
            await bus.publish(Topics.SESSION_EVENT, {"action": "close_position", "trade_id": _active_trade_id, "reason": "litmus_test"}, source="LITMUS")
        except asyncio.TimeoutError:
            logger.warning("LITMUS TEST: PE fill timed out")

async def _fire_test_trade(ctx, direction: str):
    # Find ATM strike using live LTP directly
    inst = state.get(ctx.symbol)
    ltp = inst.ltp if inst.ltp > 0 else ctx.ltp
    
    if ltp <= 0:
        logger.warning("LITMUS TEST: Cannot fire, LTP is 0")
        return

    strike = round(ltp / 50) * 50
    sec_id = None
    prem   = 0.0
    
    from core import instrument_master
    symbol_strikes = instrument_master.OPTION_STRIKE_IDS.get(ctx.symbol, {})
    if symbol_strikes:
        available_strikes = list(symbol_strikes.keys())
        nearest_strike = min(available_strikes, key=lambda x: abs(x - strike))
        ids = symbol_strikes[nearest_strike]
        sec_id = ids.get(direction)
        strike = nearest_strike
        
        # Try to get live premium from chain
        if strike in inst.option_chain:
            opt = inst.option_chain[strike]
            prem = opt.ce_ltp if direction == "CE" else opt.pe_ltp
    
    if not sec_id:
        logger.warning("LITMUS TEST: No security ID found for %s %s", ctx.symbol, direction)
        return

    # Critical: If we still don't have a premium, wait or abort. 
    # Don't use fallback 100.0 if we want to be precise.
    if prem <= 0:
        logger.warning("LITMUS TEST: Premium for strike %.0f is 0. Aborting.", strike)
        return

    signal = Signal(
        strategy_id = "LITMUS",
        instrument = ctx.symbol,
        direction = direction,
        side = "BUY",
        regime_required = ["TRENDING", "LOW", "VOLATILE", "SIDEWAYS"],
        entry_premium = prem,
        sl_premium = prem * 0.5,
        t1_premium = prem * 1.5,
        t2_premium = prem * 2.0,
        strike = strike,
        security_id = sec_id,
        score_vix = 1.0,
        score_breadth = 1.0,
        notes = f"LITMUS TEST FORCE TRADE @ {prem}",
        lot_size = 75 if ctx.symbol == "NIFTY" else 15, # Dynamic lot size
        final_lots = 1
    )
    signal.recompute()
    await bus.publish(Topics.SIGNAL, signal, source="LITMUS")

def register():
    bus.subscribe(Topics.ORDER_FILL, on_order_fill)
    asyncio.create_task(run_litmus_test())
    logger.info("Strategy LITMUS registered (startup task created)")
