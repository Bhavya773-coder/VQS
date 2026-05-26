"""
option_chain_loader.py — polls Dhan option chain REST API every 3 minutes.

Runtime-4 fix: tracks chain staleness; if REST poll fails for >5 minutes,
               falls back to tick-updated LTP/OI from _handle_option_tick.
               Strategies still have valid premiums from live ticks.
"""
from __future__ import annotations
import asyncio
import logging
import os
from collections import deque
from datetime import datetime, timedelta
from functools import partial
from typing import Optional

from dotenv import load_dotenv

from core.market_state import MarketState, OptionStrike, OptionGreeks
from core.event_bus import bus, Topics

logger = logging.getLogger(__name__)
state  = MarketState()

load_dotenv()
_CLIENT_ID = os.getenv("DHAN_CLIENT_ID", "")
_API_TOKEN  = os.getenv("DHAN_API_TOKEN",  "")

_STRIKE_INTERVALS = {"NIFTY": 50, "BANKNIFTY": 100}
_UNDERLYING = {
    "NIFTY":     {"scrip": 13, "segment": "IDX_I"},
    "BANKNIFTY": {"scrip": 25, "segment": "IDX_I"},
}

_iv_history: dict[str, deque] = {
    "NIFTY":     deque(maxlen=500),
    "BANKNIFTY": deque(maxlen=500),
}

EXPIRY_DATES: dict[str, str] = {}

# Runtime-4: track last successful refresh timestamp
_last_success: dict[str, Optional[datetime]] = {"NIFTY": None, "BANKNIFTY": None}
_MAX_STALE_SECONDS = 300   # 5 minutes

_dhan = None


def _get_dhan():
    global _dhan
    if _dhan is None:
        from dhanhq import dhanhq as DhanHQ
        _dhan = DhanHQ(_CLIENT_ID, _API_TOKEN)
    return _dhan


def chain_is_stale(symbol: str) -> bool:
    """True if last REST refresh was more than 5 minutes ago."""
    last = _last_success.get(symbol)
    if last is None:
        return True
    return (datetime.now() - last).total_seconds() > _MAX_STALE_SECONDS


async def run_forever() -> None:
    logger.info("OptionChainLoader started — refreshing every 3 minutes")
    await asyncio.sleep(5)

    while True:
        # Gate: only refresh during market hours (09:00–15:35)
        from datetime import datetime as _dt, time as _time
        _now = _dt.now().time()
        if not (_time(9, 0) <= _now <= _time(15, 35)):
            await asyncio.sleep(60)
            continue
        for symbol in ("NIFTY", "BANKNIFTY"):
            try:
                logger.info("Refreshing chain for %s...", symbol)
                await asyncio.sleep(5)  # Avoid rate limit on consecutive requests
                await _refresh(symbol)
                logger.info("Chain refreshed for %s", symbol)
            except Exception as exc:
                logger.warning("Chain refresh error %s: %s", symbol, exc)
                # Runtime-4: log staleness warning
                if chain_is_stale(symbol):
                    logger.warning(
                        "Chain %s is STALE (>%ds) — strategies using tick-updated "
                        "LTP/OI from feed. Greeks/IV may be outdated.",
                        symbol, _MAX_STALE_SECONDS,
                    )
        await asyncio.sleep(180)


async def _refresh(symbol: str) -> None:
    from core import instrument_master

    inst   = state.get(symbol)
    ltp    = inst.ltp
    expiry = EXPIRY_DATES.get(symbol) or instrument_master.EXPIRY_DATES.get(symbol)

    if ltp <= 0 or not expiry:
        return

    underlying = _UNDERLYING[symbol]
    loop = asyncio.get_running_loop()
    
    try:
        # Runtime-4: add 10s timeout to prevent hanging executor threads
        resp = await asyncio.wait_for(
            loop.run_in_executor(
                None,
                partial(_get_dhan().option_chain,
                        underlying["scrip"], underlying["segment"], expiry)
            ),
            timeout=10.0
        )
    except asyncio.TimeoutError:
        logger.warning("Chain refresh TIMEOUT %s (>10s)", symbol)
        return
    except Exception as exc:
        logger.warning("Chain refresh API exception %s: %s", symbol, exc)
        return

    if not resp or resp.get("status") != "success":
        logger.warning("Chain refresh failed %s: %s", symbol, (resp or {}).get("remarks", "no response"))
        return

    # Robust extraction of option chain data
    data_payload = resp.get("data", {})
    oc_data = data_payload.get("oc")
    if not oc_data:
        inner = data_payload.get("data")
        if isinstance(inner, dict):
            oc_data = inner.get("oc") or inner
        else:
            oc_data = inner
    
    if not oc_data:
        oc_data = data_payload.get("options") or data_payload.get("option_chain")
    
    if not oc_data:
        logger.warning("Chain refresh %s: empty oc_data. status=%s resp_keys=%s data_keys=%s",
                       symbol, resp.get("status"), list(resp.keys()), list(data_payload.keys()))
        return

    sec_lookup = instrument_master.OPTION_SECURITY_IDS.get(symbol, {})
    interval   = _STRIKE_INTERVALS[symbol]
    atm        = round(ltp / interval) * interval
    min_strike = atm - interval * 15
    max_strike = atm + interval * 15

    new_chain: dict[float, OptionStrike] = {}

    # Handle both list of rows and dict of strikes
    rows = []
    if isinstance(oc_data, list):
        rows = oc_data
    elif isinstance(oc_data, dict):
        for strike_val, strike_info in oc_data.items():
            if isinstance(strike_info, dict):
                rows.append({
                    "strike_price": strike_val,
                    "call_options": strike_info.get("ce", strike_info.get("call_options", {})),
                    "put_options":  strike_info.get("pe", strike_info.get("put_options", {})),
                })

    for row in rows:
        strike = float(row.get("strike_price", 0))
        if strike < min_strike or strike > max_strike:
            continue

        call = row.get("call_options", {}) or {}
        put  = row.get("put_options",  {}) or {}

        ids = sec_lookup.get(strike, {})
        opt = OptionStrike(
            strike         = strike,
            ce_ltp         = _f(call.get("last_price", call.get("ltp", 0))),
            pe_ltp         = _f(put.get( "last_price", put.get( "ltp", 0))),
            ce_oi          = _i(call.get("oi",     0)),
            pe_oi          = _i(put.get( "oi",     0)),
            ce_volume      = _i(call.get("volume", 0)),
            pe_volume      = _i(put.get( "volume", 0)),
            ce_security_id = ids.get("CE", ""),
            pe_security_id = ids.get("PE", ""),
            ce_greeks      = OptionGreeks(
                delta = _f(call.get("greeks", {}).get("delta", 0)),
                gamma = _f(call.get("greeks", {}).get("gamma", 0)),
                theta = _f(call.get("greeks", {}).get("theta", 0)),
                vega  = _f(call.get("greeks", {}).get("vega",  0)),
                iv    = _f(call.get("implied_volatility",  call.get("iv", 0))),
            ),
            pe_greeks      = OptionGreeks(
                delta = _f(put.get("greeks", {}).get("delta", 0)),
                gamma = _f(put.get("greeks", {}).get("gamma", 0)),
                theta = _f(put.get("greeks", {}).get("theta", 0)),
                vega  = _f(put.get("greeks", {}).get("vega",  0)),
                iv    = _f(put.get("implied_volatility",  put.get("iv", 0))),
            ),
        )
        new_chain[strike] = opt

    if not new_chain:
        return

    inst.option_chain = new_chain
    _last_success[symbol] = datetime.now()   # Runtime-4: mark success

    # Sync vec_chain with refreshed option chain
    vec = inst.vec_chain
    for i, strike_val in enumerate(vec.strikes):
        opt_strike = new_chain.get(float(strike_val))
        if opt_strike:
            vec.ce_ltp[i] = opt_strike.ce_ltp
            vec.pe_ltp[i] = opt_strike.pe_ltp
            vec.ce_oi[i]  = opt_strike.ce_oi
            vec.pe_oi[i]  = opt_strike.pe_oi
            if opt_strike.ce_bid > 0: vec.ce_bid[i] = opt_strike.ce_bid
            if opt_strike.ce_ask > 0: vec.ce_ask[i] = opt_strike.ce_ask
            if opt_strike.pe_bid > 0: vec.pe_bid[i] = opt_strike.pe_bid
            if opt_strike.pe_ask > 0: vec.pe_ask[i] = opt_strike.pe_ask
            
            vec.ce_delta[i] = float(opt_strike.ce_greeks.delta)
            vec.ce_gamma[i] = float(opt_strike.ce_greeks.gamma)
            vec.pe_delta[i] = float(abs(opt_strike.pe_greeks.delta))
            vec.pe_gamma[i] = float(opt_strike.pe_greeks.gamma)

    total_ce = sum(o.ce_oi for o in new_chain.values())
    total_pe = sum(o.pe_oi for o in new_chain.values())
    if total_ce > 0:
        inst.pcr = round(total_pe / total_ce, 3)

    atm_opt = new_chain.get(atm)
    if atm_opt and atm_opt.ce_greeks.iv > 0:
        hist = _iv_history[symbol]
        hist.append(atm_opt.ce_greeks.iv)
        if len(hist) >= 10:
            current_iv = atm_opt.ce_greeks.iv
            below = sum(1 for v in hist if v <= current_iv)
            inst.iv_percentile = round(100 * below / len(hist), 1)

    populated = sum(1 for o in new_chain.values() if o.ce_security_id)
    logger.info(
        "Chain %s: %d strikes ATM=%.0f | CE=₹%.2f (Δ%.2f) | PE=₹%.2f (Δ%.2f) | PCR=%.2f",
        symbol, len(new_chain), atm,
        atm_opt.ce_ltp if atm_opt else 0,
        atm_opt.ce_greeks.delta if atm_opt else 0,
        atm_opt.pe_ltp if atm_opt else 0,
        atm_opt.pe_greeks.delta if atm_opt else 0,
        inst.pcr
    )

    await bus.publish(
        Topics.OPTION_CHAIN,
        {"symbol": symbol, "strikes": len(new_chain), "atm": atm},
        source="option_chain_loader",
    )


def _f(v) -> float:
    try:
        return float(v) if v is not None else 0.0
    except (ValueError, TypeError):
        return 0.0


def _i(v) -> int:
    try:
        return int(float(v)) if v is not None else 0
    except (ValueError, TypeError):
        return 0
