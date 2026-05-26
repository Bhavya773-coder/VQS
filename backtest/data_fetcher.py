"""
data_fetcher.py — Pulls 1-min OHLCV from Dhan API for backtesting.

Uses the same intraday_minute_data() endpoint as warmup_loader.py.
Data is cached to backtest/data/<symbol>_<from>_<to>.csv so reruns
don't need API calls. Use --refresh to force re-download.

Dhan limitation: max 5 trading days per API call.
We chunk the date range into 5-day windows automatically.

Security IDs: We auto-resolve the nearest upcoming FUTIDX contract
from security_id_list.csv (root of the project). The segment is
always NSE_FNO with instrument_type FUTIDX.
"""
from __future__ import annotations

import logging
import os
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd

logger = logging.getLogger(__name__)

DATA_DIR = Path(__file__).parent / "data"
DATA_DIR.mkdir(exist_ok=True)

# CSV lives at project root — two levels up from backtest/
SECURITY_CSV = Path(__file__).parent.parent / "security_id_list.csv"

# Cache resolved IDs for the session
_resolved_futures_ids: Dict[str, str] = {}


def _resolve_futures_id(symbol: str, for_date: Optional[date] = None) -> str:
    """
    Look up the nearest upcoming FUTIDX security_id for `symbol`
    from security_id_list.csv.

    Returns the Dhan security_id as a string.
    Raises RuntimeError if CSV is missing or no contract found.
    """
    cache_key = f"{symbol}_{for_date or 'today'}"
    if cache_key in _resolved_futures_ids:
        return _resolved_futures_ids[cache_key]

    if not SECURITY_CSV.exists():
        raise RuntimeError(
            f"security_id_list.csv not found at {SECURITY_CSV}. "
            "It must be present in the project root."
        )

    ref_date = for_date or date.today()

    # Load only the FUTIDX rows (large file — filter early)
    df = pd.read_csv(SECURITY_CSV, low_memory=False)
    fut = df[df["SEM_INSTRUMENT_NAME"] == "FUTIDX"].copy()

    # Match NIFTY futures (exclude BANKNIFTY, MIDCAP, FINNIFTY, etc.)
    if symbol == "NIFTY":
        mask = (
            fut["SEM_TRADING_SYMBOL"].str.startswith("NIFTY-", na=False)
        )
    elif symbol == "BANKNIFTY":
        mask = fut["SEM_TRADING_SYMBOL"].str.startswith("BANKNIFTY-", na=False)
    else:
        raise ValueError(f"Unknown symbol: {symbol}")

    contracts = fut[mask].copy()
    if contracts.empty:
        raise RuntimeError(f"No FUTIDX contracts found for {symbol} in CSV")

    # Parse expiry date and find nearest upcoming contract
    contracts["expiry_dt"] = pd.to_datetime(
        contracts["SEM_EXPIRY_DATE"], errors="coerce"
    ).dt.date
    upcoming = contracts[contracts["expiry_dt"] >= ref_date].sort_values("expiry_dt")

    if upcoming.empty:
        # Fall back to the latest available contract
        upcoming = contracts.sort_values("expiry_dt", ascending=False)

    row = upcoming.iloc[0]
    sec_id = str(int(row["SEM_SMST_SECURITY_ID"]))
    logger.info(
        "Resolved %s futures: %s (ID=%s, expiry=%s)",
        symbol, row["SEM_TRADING_SYMBOL"], sec_id, row["expiry_dt"]
    )
    _resolved_futures_ids[cache_key] = sec_id
    return sec_id


def _is_trading_day(d: date) -> bool:
    return d.weekday() < 5   # Mon–Fri only (no holiday filtering for now)


def _trading_days_between(start: date, end: date) -> List[date]:
    days = []
    cur = start
    while cur <= end:
        if _is_trading_day(cur):
            days.append(cur)
        cur += timedelta(days=1)
    return days


def _chunk_dates(days: List[date], chunk_size: int = 5) -> List[tuple[date, date]]:
    """Split a list of trading days into (from, to) chunks of max chunk_size."""
    chunks = []
    for i in range(0, len(days), chunk_size):
        batch = days[i:i + chunk_size]
        chunks.append((batch[0], batch[-1]))
    return chunks



def _cache_path(symbol: str, from_date: date, to_date: date) -> Path:
    return DATA_DIR / f"{symbol}_{from_date}_{to_date}.csv"


def _fetch_chunk(dhan, symbol: str, from_date: date, to_date: date) -> Optional[pd.DataFrame]:
    """Fetch a single 5-day chunk from Dhan API."""
    sec_id = _resolve_futures_id(symbol, from_date)
    cache = _cache_path(symbol, from_date, to_date)

    if cache.exists():
        logger.info("Cache hit: %s", cache.name)
        df = pd.read_csv(cache, parse_dates=["timestamp"])
        return df

    logger.info("Fetching %s %s → %s from Dhan API...", symbol, from_date, to_date)
    try:
        resp = dhan.intraday_minute_data(
            security_id      = sec_id,
            exchange_segment = "NSE_FNO",
            instrument_type  = "FUTIDX",
            from_date        = from_date.strftime("%Y-%m-%d"),
            to_date          = to_date.strftime("%Y-%m-%d"),
            interval         = 1,
        )
    except Exception as e:
        logger.error("Dhan API error for %s [%s→%s]: %s", symbol, from_date, to_date, e)
        return None

    if not resp or resp.get("status") != "success":
        err = (resp or {}).get("remarks", str(resp))
        logger.warning("API non-success for %s: %s", symbol, err)
        return None

    data = resp.get("data", {})
    opens  = data.get("open",      [])
    highs  = data.get("high",      [])
    lows   = data.get("low",       [])
    closes = data.get("close",     [])
    vols   = data.get("volume",    [])
    ts_arr = data.get("timestamp", [])

    if not opens:
        logger.warning("No bars returned for %s %s→%s", symbol, from_date, to_date)
        return None

    rows = []
    for i in range(len(opens)):
        try:
            ts = datetime.fromtimestamp(ts_arr[i]) if ts_arr else \
                 datetime.combine(from_date, datetime.min.time()) + timedelta(minutes=i)
            rows.append({
                "timestamp": ts,
                "open":      float(opens[i]),
                "high":      float(highs[i]),
                "low":       float(lows[i]),
                "close":     float(closes[i]),
                "volume":    int(vols[i]) if i < len(vols) else 0,
            })
        except (ValueError, TypeError, IndexError):
            continue

    if not rows:
        return None

    df = pd.DataFrame(rows)
    df = df.sort_values("timestamp").reset_index(drop=True)
    df.to_csv(cache, index=False)
    logger.info("Cached %d bars for %s → %s", len(df), symbol, cache.name)
    return df


def _add_derived_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Add VWAP, returns, and date column to a DataFrame of 1-min bars."""
    df = df.copy()
    df["date"] = df["timestamp"].dt.date

    # VWAP computed cumulatively per session day
    df["tp"] = (df["high"] + df["low"] + df["close"]) / 3
    df["cum_tp_vol"] = 0.0
    df["cum_vol"] = 0.0

    rows = []
    for d, group in df.groupby("date", sort=False):
        group = group.copy()
        group["cum_tp_vol"] = (group["tp"] * group["volume"]).cumsum()
        group["cum_vol"]    = group["volume"].cumsum()
        group["vwap"] = group["cum_tp_vol"] / group["cum_vol"].replace(0, float("nan"))
        group["vwap"] = group["vwap"].fillna(group["close"])
        rows.append(group)

    df = pd.concat(rows).sort_values("timestamp").reset_index(drop=True)
    df["returns"] = df["close"].pct_change().fillna(0.0)
    return df


def fetch_data(
    dhan,
    symbol: str,
    num_days: int = 100,
    end_date: Optional[date] = None,
    refresh: bool = False,
) -> pd.DataFrame:
    """
    Fetch num_days of 1-min OHLCV for symbol (NIFTY or BANKNIFTY).

    Args:
        dhan:      dhanhq client instance
        symbol:    "NIFTY" or "BANKNIFTY"
        num_days:  number of trading days (default 20 = ~1 month)
        end_date:  last trading day (default: yesterday)
        refresh:   if True, delete cache and re-fetch from API

    Returns:
        DataFrame with columns: timestamp, open, high, low, close, volume, vwap, date
    """
    if end_date is None:
        end_date = date.today() - timedelta(days=1)
        # Walk back to Friday if weekend
        while not _is_trading_day(end_date):
            end_date -= timedelta(days=1)

    # Build full list of trading days going back num_days
    all_days: List[date] = []
    cur = end_date
    while len(all_days) < num_days:
        if _is_trading_day(cur):
            all_days.append(cur)
        cur -= timedelta(days=1)
    all_days.reverse()

    if refresh:
        for from_d, to_d in _chunk_dates(all_days):
            p = _cache_path(symbol, from_d, to_d)
            if p.exists():
                p.unlink()
                logger.info("Deleted cache: %s", p.name)

    chunks = _chunk_dates(all_days)
    dfs = []
    for from_d, to_d in chunks:
        chunk_df = _fetch_chunk(dhan, symbol, from_d, to_d)
        if chunk_df is not None and not chunk_df.empty:
            dfs.append(chunk_df)

    if not dfs:
        raise RuntimeError(f"No data fetched for {symbol}. Check API credentials and plan.")

    combined = pd.concat(dfs, ignore_index=True)
    combined = combined.sort_values("timestamp").reset_index(drop=True)
    combined = combined.drop_duplicates(subset=["timestamp"]).reset_index(drop=True)
    combined = _add_derived_columns(combined)

    logger.info(
        "Loaded %d bars for %s (%s → %s)",
        len(combined), symbol,
        combined["timestamp"].iloc[0].date(),
        combined["timestamp"].iloc[-1].date(),
    )
    return combined


def get_trading_dates(df: pd.DataFrame) -> List[date]:
    """Return sorted list of unique trading dates in the DataFrame."""
    return sorted(df["date"].unique())
