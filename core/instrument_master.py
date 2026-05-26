"""
instrument_master.py — session-start data loader.

v5 — 7-gap audit fixes:
  Boot-1: fetch_all() has 30s timeout + abort flag; alerts if <50 strikes loaded
  Boot-3: validates NIFTY != BANKNIFTY futures ID after load (collision guard)
"""
from __future__ import annotations
import logging
import threading
import warnings
from datetime import date, datetime
import time
from typing import Optional

logger = logging.getLogger(__name__)

FUTURES_SECURITY_IDS: dict[str, str]   = {}
EXPIRY_DATES:         dict[str, str]   = {}
OPTION_SECURITY_IDS:  dict[str, dict]  = {}
PREV_CLOSE:           dict[str, float] = {}
INITIAL_OPTION_CHAIN: dict[str, dict]  = {}

# Alias used by feed_handler.py
OPTION_STRIKE_IDS: dict[str, dict] = OPTION_SECURITY_IDS

# Boot-1: abort flag — set True if startup fails hard; main.py checks this
BOOT_ABORT: bool = False
BOOT_WARNINGS: list[str] = []


def _parse(val):
    import pandas as pd
    s = str(val).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%d-%b-%Y",
                "%d-%b-%y", "%d-%m-%Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    try:
        return pd.to_datetime(s).date()
    except Exception:
        return None


def fetch_all(access_token: str, client_id: str) -> None:
    """
    Boot-1 fix: run with a 30-second hard timeout.
    Sets BOOT_ABORT=True and populates BOOT_WARNINGS if critical data missing.
    """
    global BOOT_ABORT
    result = {}

    def _run():
        try:
            from dhanhq import dhanhq as DhanHQ
            dhan = DhanHQ(client_id, access_token)
            df   = _load_master(dhan)
            if df is not None:
                _fetch_futures(df)
                _fetch_expiry_dates(df)
                _build_option_security_ids(df)
            _fetch_option_chain(dhan)
            result["ok"] = True
        except Exception as exc:
            logger.exception("fetch_all error: %s", exc)
            result["error"] = str(exc)

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    t.join(timeout=30)

    if t.is_alive():
        msg = "fetch_all TIMED OUT after 30s — instrument master may be incomplete"
        logger.critical(msg)
        BOOT_WARNINGS.append(msg)
        # Don't abort on timeout — partial data is better than nothing

    # ── Boot-3: validate futures ID collision ─────────────────────────────
    nifty_id = FUTURES_SECURITY_IDS.get("NIFTY", "")
    bank_id  = FUTURES_SECURITY_IDS.get("BANKNIFTY", "")

    if nifty_id and bank_id and nifty_id == bank_id:
        msg = (f"CRITICAL: NIFTY and BANKNIFTY have same futures ID ({nifty_id}). "
               f"Symbol collision — feed will route both to same instrument. ABORTING.")
        logger.critical(msg)
        BOOT_WARNINGS.append(msg)
        BOOT_ABORT = True
        return

    if not nifty_id:
        msg = "WARNING: No futures ID for NIFTY — volume data will be degraded"
        logger.warning(msg)
        BOOT_WARNINGS.append(msg)

    if not bank_id:
        msg = "WARNING: No futures ID for BANKNIFTY — volume data will be degraded"
        logger.warning(msg)
        BOOT_WARNINGS.append(msg)

    # ── Boot-1: strike count validation ───────────────────────────────────
    for symbol in ("NIFTY", "BANKNIFTY"):
        n_strikes = len(OPTION_SECURITY_IDS.get(symbol, {}))
        if n_strikes == 0:
            msg = (f"CRITICAL: 0 option security IDs loaded for {symbol}. "
                   f"All strategies will reject signals. Check Dhan API plan.")
            logger.critical(msg)
            BOOT_WARNINGS.append(msg)
            BOOT_ABORT = True
        elif n_strikes < 50:
            msg = (f"WARNING: Only {n_strikes} option strikes loaded for {symbol} "
                   f"(expected 100+). Chain may be incomplete.")
            logger.warning(msg)
            BOOT_WARNINGS.append(msg)
        else:
            logger.info("Boot OK: %s — %d option strikes loaded", symbol, n_strikes)


def _load_master(dhan):
    import pandas as pd
    logger.info("Fetching Dhan instrument master...")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        df = dhan.fetch_security_list(mode="compact")
    if df is None or df.empty:
        logger.warning("fetch_security_list returned empty")
        return None
    logger.info("Master: %d rows", len(df))
    return df


def _fetch_futures(df) -> None:
    import pandas as pd
    today = date.today()

    seg_mask  = df["SEM_EXM_EXCH_ID"].astype(str).str.strip() == "NSE"
    inst_mask = df["SEM_INSTRUMENT_NAME"].astype(str).str.strip() == "FUTIDX"
    fut_df    = df[seg_mask & inst_mask].copy()


    fut_df["_exp"] = fut_df["SEM_EXPIRY_DATE"].apply(_parse)
    valid = fut_df[fut_df["_exp"].notna() & (fut_df["_exp"] >= today)]

    for sym_key, pattern in [
        ("NIFTY",     r"^NIFTY-(?!.*BANK)"),
        ("BANKNIFTY", r"^BANKNIFTY-"),
    ]:
        sub = valid[valid["SEM_TRADING_SYMBOL"].astype(str).str.upper()
                    .str.match(pattern, na=False)]
        sub = sub.sort_values("_exp")
        if sub.empty:
            logger.warning("No near-month futures for %s", sym_key)
            continue
        row    = sub.iloc[0]
        sec_id = str(int(float(str(row["SEM_SMST_SECURITY_ID"]).strip())))
        expiry = row["_exp"]
        FUTURES_SECURITY_IDS[sym_key] = sec_id
        # EXPIRY_DATES[sym_key]         = str(expiry)  # Handled by _fetch_expiry_dates
        logger.info("Futures: %-22s  id=%-8s  expiry=%s",
                    row["SEM_TRADING_SYMBOL"], sec_id, expiry)


def _fetch_expiry_dates(df) -> None:
    """
    Prioritize OPTIDX (weekly) expiry over FUTIDX (monthly).
    """
    import pandas as pd
    today = date.today()

    seg_mask  = df["SEM_EXM_EXCH_ID"].astype(str).str.strip() == "NSE"
    
    for sym_key, pattern in [
        ("NIFTY",     r"^NIFTY-(?!.*BANK)"),
        ("BANKNIFTY", r"^BANKNIFTY-"),
    ]:
        # Try Options first (for weekly expiries)
        opt_df = df[seg_mask & (df["SEM_INSTRUMENT_NAME"].astype(str).str.strip() == "OPTIDX")].copy()
        opt_df["_exp"] = opt_df["SEM_EXPIRY_DATE"].apply(_parse)
        sub_opt = opt_df[opt_df["SEM_TRADING_SYMBOL"].astype(str).str.upper().str.match(pattern, na=False)]
        sub_opt = sub_opt[sub_opt["_exp"] >= today].sort_values("_exp")

        if not sub_opt.empty:
            expiry = sub_opt.iloc[0]["_exp"]
            EXPIRY_DATES[sym_key] = str(expiry)
            logger.info("Expiry (%s): %s (from OPTIDX weekly)", sym_key, expiry)
            continue

        # Fallback to Futures
        fut_df = df[seg_mask & (df["SEM_INSTRUMENT_NAME"].astype(str).str.strip() == "FUTIDX")].copy()
        fut_df["_exp"] = fut_df["SEM_EXPIRY_DATE"].apply(_parse)
        sub_fut = fut_df[fut_df["SEM_TRADING_SYMBOL"].astype(str).str.upper().str.match(pattern, na=False)]
        sub_fut = sub_fut[sub_fut["_exp"] >= today].sort_values("_exp")

        if not sub_fut.empty:
            expiry = sub_fut.iloc[0]["_exp"]
            EXPIRY_DATES[sym_key] = str(expiry)
            logger.info("Expiry (%s): %s (from FUTIDX monthly)", sym_key, expiry)
        else:
            logger.warning("No expiry found for %s", sym_key)


def _build_option_security_ids(df) -> None:
    import pandas as pd
    today = date.today()

    seg_mask  = df["SEM_EXM_EXCH_ID"].astype(str).str.strip() == "NSE"
    inst_mask = df["SEM_INSTRUMENT_NAME"].astype(str).str.strip() == "OPTIDX"
    opt_df    = df[seg_mask & inst_mask].copy()

    if opt_df.empty:
        logger.warning("No OPTIDX rows found in master")
        return


    opt_df["_exp"] = opt_df["SEM_EXPIRY_DATE"].apply(_parse)

    for sym_key, sym_pattern in [
        ("NIFTY",     r"^NIFTY-(?!.*BANK)"),
        ("BANKNIFTY", r"^BANKNIFTY-"),
    ]:
        expiry_str = EXPIRY_DATES.get(sym_key)
        if not expiry_str:
            continue
        expiry_dt = _parse(expiry_str)

        mask = (
            opt_df["SEM_TRADING_SYMBOL"].astype(str).str.upper()
            .str.match(sym_pattern, na=False)
            & (opt_df["_exp"] == expiry_dt)
        )
        sub = opt_df[mask]

        if sub.empty:
            logger.warning("No option security IDs for %s expiry=%s",
                           sym_key, expiry_str)
            continue

        lookup: dict[float, dict[str, str]] = {}
        for _, row in sub.iterrows():
            try:
                strike   = float(row["SEM_STRIKE_PRICE"])
                opt_type = str(row["SEM_OPTION_TYPE"]).strip().upper()
                sec_id   = str(int(float(str(row["SEM_SMST_SECURITY_ID"]).strip())))
                if strike not in lookup:
                    lookup[strike] = {}
                lookup[strike][opt_type] = sec_id
            except (ValueError, TypeError):
                continue

        OPTION_SECURITY_IDS[sym_key] = lookup
        logger.info("Option security IDs: %s  %d strikes  expiry=%s",
                    sym_key, len(lookup), expiry_str)

    _apply_security_ids_to_chain()


def _apply_security_ids_to_chain() -> None:
    from core.market_state import MarketState, OptionStrike
    state = MarketState()
    for sym_key, lookup in OPTION_SECURITY_IDS.items():
        inst  = state.get(sym_key)
        chain = inst.option_chain
        for strike, ids in lookup.items():
            if strike not in chain:
                chain[strike] = OptionStrike(strike=strike)
            opt = chain[strike]
            opt.ce_security_id = ids.get("CE", "")
            opt.pe_security_id = ids.get("PE", "")
        logger.info("Pre-populated %s option chain with %d strikes from master",
                    sym_key, len(lookup))


def _fetch_option_chain(dhan) -> None:
    from core.market_state import MarketState, OptionStrike, OptionGreeks
    state = MarketState()

    UNDERLYING = {
        "NIFTY":     {"scrip": 13, "segment": "IDX_I"},
        "BANKNIFTY": {"scrip": 25, "segment": "IDX_I"},
    }

    for symbol, info in UNDERLYING.items():
        expiry = EXPIRY_DATES.get(symbol)
        if not expiry:
            logger.warning("No expiry for %s — skipping chain fetch", symbol)
            continue

        try:
            time.sleep(5)  # Avoid rate limit on consecutive option chain requests
            resp = dhan.option_chain(info["scrip"], info["segment"], expiry)

            if not resp or resp.get("status") != "success":
                logger.warning("Option chain API failed %s: %s",
                               symbol, (resp or {}).get("remarks", "no response"))
                continue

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
                logger.warning("Empty option chain for %s. Response keys: %s. Data keys: %s", 
                               symbol, list(resp.keys()), list(data_payload.keys()))
                continue

            sec_lookup = OPTION_SECURITY_IDS.get(symbol, {})
            chain: dict[float, OptionStrike] = {}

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
                call   = row.get("call_options", {}) or {}
                put    = row.get("put_options",  {}) or {}

                ids    = sec_lookup.get(strike, {})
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
                chain[strike] = opt

            inst = state.get(symbol)
            inst.option_chain = chain
            INITIAL_OPTION_CHAIN[symbol] = chain

            total_ce = sum(o.ce_oi for o in chain.values())
            total_pe = sum(o.pe_oi for o in chain.values())
            if total_ce > 0:
                inst.pcr = round(total_pe / total_ce, 3)

            populated = sum(1 for o in chain.values() if o.ce_security_id)
            logger.info("Option chain: %s  %d strikes  PCR=%.2f  %d with security_id",
                        symbol, len(chain), inst.pcr, populated)
            if not populated:
                logger.warning("%s: security_ids missing — check OPTIDX expiry %s",
                               symbol, expiry)

        except Exception as exc:
            logger.warning("Option chain fetch error %s: %s", symbol, exc)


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
