"""
warmup_loader.py — loads historical bars at startup for strategy warm-up.

v9 (complete rewrite):

  FIX 1: Bar count raised 50 → 100. Industry standard = 3× longest period
          (EMA21 = 63 bars minimum). 100 gives reliable ATR/RSI/BB from bar #1.

  FIX 2: VWAP isolation. Historical bars loaded into inst.warmup_bars, NOT
          inst.bars_1m. Indicators (ATR/RSI/EMA/BB) seeded from warmup_bars.
          inst.bars_1m stays empty until 09:15 — VWAP resets cleanly at open.
          This fixes the gap-day VWAP anchor problem where yesterday's bars
          made VWAP show a false +1.5% deviation at today's open.

  FIX 3: SMC structure seeded from historical bars. At 09:15, smc_1m and
          smc_15m now have real trend/BOS/CHoCH context instead of NEUTRAL.
          trend_classifier bos_count_since_choch also pre-seeded. Removes the
          10-30 min blind spot where all VWAP/ORB/EMA signals were blocked.

  FIX 4: Today's pre-open bars loaded first (08:00-09:14) if available.
          Falls back to yesterday's session bars. Gives correct ATR for gap
          days where prev session volatility differs from current.

  FIX 5: Crash recovery — load today's intraday bars from local CSV cache
          (/logs/bars_YYYY-MM-DD_SYMBOL.csv) if engine restarts mid-session.
          Feed handler writes this file on every bar close.

  FIX 6: Global bias upgraded — uses live pre-open index LTP vs prev_close
          at boot time (09:00-09:14) rather than yesterday's last bar.
"""
from __future__ import annotations
import csv
import logging
import os
from datetime import date, datetime, timedelta

from core.market_state import MarketState, OHLCBar
from utils.smc import update_structure

logger = logging.getLogger(__name__)

WARMUP_BARS   = 100   # FIX 1: was 50
BARS_LOG_DIR  = "logs"


def load_history(dhan) -> None:
    """
    Pre-load historical bars and previous day close into MarketState.
    Called once at startup, after option chain loads.
    Safe to fail — strategies still work, just with 25-min delay.
    """
    state = MarketState()
    from core import instrument_master
    FUT_IDS = instrument_master.FUTURES_SECURITY_IDS

    for symbol in ("NIFTY", "BANKNIFTY"):
        try:
            sec_id = FUT_IDS.get(symbol)
            if not sec_id:
                logger.warning("No futures ID for %s — skipping warm-up", symbol)
                continue

            _load_prev_close(dhan, symbol, sec_id)

            # FIX 5: Try crash-recovery from today's bar cache first
            if _load_from_cache(symbol):
                logger.info("Warm-up %s: loaded from today's bar cache", symbol)
            else:
                _load_intraday_bars(dhan, symbol, sec_id)

        except Exception as exc:
            logger.warning("Warm-up error for %s: %s — engine continues", symbol, exc)

    try:
        _calculate_global_bias()
    except Exception as e:
        logger.warning("Global Bias calculation failed: %s", e)


# ── FIX 5: Crash recovery from daily bar cache ─────────────────────────────

def _load_from_cache(symbol: str) -> bool:
    """
    Load today's completed bars from CSV written by feed_handler.
    Returns True if ≥5 bars loaded (enough to be useful).
    """
    state = MarketState()
    inst  = state.get(symbol)
    today = date.today().strftime("%Y-%m-%d")
    path  = os.path.join(BARS_LOG_DIR, f"bars_{today}_{symbol}.csv")
    if not os.path.exists(path):
        return False
    try:
        bars = []
        with open(path, newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                bars.append(OHLCBar(
                    open      = float(row["open"]),
                    high      = float(row["high"]),
                    low       = float(row["low"]),
                    close     = float(row["close"]),
                    volume    = int(row.get("volume", 0)),
                    timestamp = datetime.fromisoformat(row["timestamp"]),
                ))
        if len(bars) < 5:
            return False
        # Today's bars go directly into bars_1m (they are this session)
        inst.bars_1m = bars
        _seed_indicators(symbol, bars)
        _seed_smc(symbol, bars)
        logger.info("Cache recovery %s: %d bars loaded", symbol, len(bars))
        return True
    except Exception as e:
        logger.debug("Cache load failed for %s: %s", symbol, e)
        return False


# ── Core historical bar load ────────────────────────────────────────────────

def _load_intraday_bars(dhan, symbol: str, sec_id: str) -> None:
    """
    FIX 1+2+3: Load 100 bars for indicator seeding.
    Bars stored in inst.warmup_bars only (NOT inst.bars_1m).
    inst.bars_1m stays clean so VWAP starts fresh at 09:15.
    SMC seeded from these bars so trend is known at open.
    """
    state = MarketState()
    inst  = state.get(symbol)
    today = date.today()

    # FIX 4: Try today's pre-open data first (08:00 quotes available by 08:55)
    bars = _try_fetch_bars(dhan, symbol, sec_id, today, today)

    # If today not available or too few bars, load yesterday
    if len(bars) < 20:
        prev = _last_trading_day(today - timedelta(days=1))
        bars = _try_fetch_bars(dhan, symbol, sec_id, prev, prev)

    # If still nothing, try 2 days back (long weekends)
    if len(bars) < 20:
        prev2 = _last_trading_day(today - timedelta(days=3))
        bars  = _try_fetch_bars(dhan, symbol, sec_id, prev2, prev2)

    # v13 fix: try 4 days back (covers 3-day weekends + single API hiccup)
    if len(bars) < 20:
        prev3 = _last_trading_day(today - timedelta(days=5))
        bars  = _try_fetch_bars(dhan, symbol, sec_id, prev3, prev3)

    # v13 fix: last resort — try fetching a 5-day window (gets at least 1 trading day)
    if len(bars) < 20:
        range_start = _last_trading_day(today - timedelta(days=7))
        bars        = _try_fetch_bars(dhan, symbol, sec_id, range_start, today)
        if bars:
            bars = bars[-WARMUP_BARS:]   # keep only the most recent bars

    if not bars:
        logger.warning("No warm-up bars found for %s — will seed from prev_close only", symbol)
        _seed_from_prev_close(symbol)
        return

    # Take last WARMUP_BARS bars
    bars = bars[-WARMUP_BARS:]

    # FIX 2: Store in warmup_bars, NOT bars_1m
    # bars_1m stays empty → VWAP resets clean at 09:15
    inst.warmup_bars = bars

    # Seed all indicators from these bars
    _seed_indicators(symbol, bars)

    # FIX 3: Seed SMC structure from historical bars
    _seed_smc(symbol, bars)

    logger.info(
        "Warm-up %s: %d bars loaded  ATR=%.2f RSI=%.1f EMA9=%.2f EMA21=%.2f",
        symbol, len(bars), inst.atr, inst.rsi, inst.ema_fast, inst.ema_slow,
    )


def _seed_from_prev_close(symbol: str) -> None:
    """
    v13 emergency seed: when all API calls fail, initialise ATR/EMA from
    prev_close so the engine has *some* context rather than pure zeros.

    prev_close is always available (loaded in _load_prev_close which runs
    before _load_intraday_bars). This prevents BANKNIFTY from booting with
    ATR=0 and SL falling back to entry_premium * 0.30.

    Synthetic indicators seeded:
      ATR  = prev_close * 0.006  (0.6% of index price = typical intraday ATR)
      EMA9 = EMA21 = prev_close  (flat — no directional bias)
      RSI  = 50.0                (neutral)
    These are conservative defaults. They will be overwritten by live bars
    within 9-21 minutes of market open.
    """
    state = MarketState()
    inst  = state.get(symbol)
    pc    = inst.prev_close
    if pc <= 0:
        logger.warning("_seed_from_prev_close %s: prev_close=0, cannot seed", symbol)
        return

    inst.atr      = round(pc * 0.006, 2)
    inst.ema_fast = pc
    inst.ema_slow = pc
    inst.rsi      = 50.0
    logger.info(
        "Warm-up %s: seeded from prev_close=%.2f (ATR=%.2f, EMA=%.2f) — "
        "no API bars available",
        symbol, pc, inst.atr, inst.ema_fast,
    )

    # Notify regime_guard that this instrument has cold-seeded SMC state.
    # This suppresses the NEUTRAL smc_15m quality penalties until the first
    # real 15m bar fires, preventing persistent quality degradation all session.
    try:
        from utils.regime_guard import mark_smc_cold_seeded as _mark
        _mark(symbol)
    except Exception:
        pass   # regime_guard not yet registered on very early boot — safe to skip


def _try_fetch_bars(dhan, symbol: str, sec_id: str,
                    from_date: date, to_date: date) -> list:
    """Fetch 1-min bars from Dhan API. Returns list of OHLCBar or []."""
    try:
        resp = dhan.intraday_minute_data(
            security_id      = sec_id,
            exchange_segment = "NSE_FNO",
            instrument_type  = "FUTIDX",
            from_date        = from_date.strftime("%Y-%m-%d"),
            to_date          = to_date.strftime("%Y-%m-%d"),
            interval         = 1,
        )
        if not resp or resp.get("status") != "success":
            err = (resp or {}).get("remarks", "") or str(resp or "")
            if "DH-902" in str(resp or "") or "451" in str(resp or ""):
                logger.warning(
                    "Intraday API: DH-902 (Data API not subscribed) for %s. "
                    "Warm-up skipped — engine will build bars from live ticks.",
                    symbol,
                )
            else:
                logger.warning("Intraday API failed for %s (%s→%s): %s",
                               symbol, from_date, to_date, err[:120])
            return []

        data   = resp.get("data", {})
        opens  = data.get("open",      [])
        highs  = data.get("high",      [])
        lows   = data.get("low",       [])
        closes = data.get("close",     [])
        vols   = data.get("volume",    [])
        ts_arr = data.get("timestamp", [])

        if not opens:
            return []

        bars = []
        for i in range(len(opens)):
            try:
                ts = (datetime.fromtimestamp(ts_arr[i]) if ts_arr
                      else datetime.combine(from_date, datetime.min.time())
                           + timedelta(minutes=i))
                bars.append(OHLCBar(
                    open      = float(opens[i]),
                    high      = float(highs[i]),
                    low       = float(lows[i]),
                    close     = float(closes[i]),
                    volume    = int(vols[i]) if i < len(vols) else 0,
                    timestamp = ts,
                ))
            except (ValueError, TypeError, IndexError):
                continue
        return bars

    except Exception as exc:
        logger.debug("_try_fetch_bars %s %s: %s", symbol, from_date, exc)
        return []


# ── Indicator seeding ────────────────────────────────────────────────────────

def _seed_indicators(symbol: str, bars: list) -> None:
    """Seed ATR/RSI/EMA/BB/VWAP from a list of OHLCBar."""
    from utils.indicators import atr, rsi, ema, vwap, bollinger_bands
    from core.config import (EMA_FAST, EMA_SLOW, ATR_PERIOD,
                              MEAN_REV_BB_PERIOD, MEAN_REV_BB_STD)
    state = MarketState()
    inst  = state.get(symbol)

    if len(bars) < 2:
        return

    closes = [b.close for b in bars]
    inst.atr      = atr(bars, ATR_PERIOD)
    inst.rsi      = rsi(closes, 14)
    inst.ema_fast = ema(closes, EMA_FAST)
    inst.ema_slow = ema(closes, EMA_SLOW)
    # NOTE: vwap here is yesterday's VWAP — used only as a reference baseline.
    # Today's session VWAP will be computed fresh from tick #1 at 09:15.
    if len(closes) >= MEAN_REV_BB_PERIOD:
        u, _, l = bollinger_bands(closes, MEAN_REV_BB_PERIOD, MEAN_REV_BB_STD)
        inst.bb_upper = u
        inst.bb_lower = l


# ── FIX 3: SMC structure seeding ─────────────────────────────────────────────

def _seed_smc(symbol: str, bars: list) -> None:
    """
    Seed smc_1m, smc_15m, and trend_classifier from historical bars.
    Without this, smc_1m.trend = NEUTRAL at 09:15 and all VWAP/ORB/EMA
    signals are blocked by the trend strength gate for the first 10-30 min.
    """
    from utils.smc import update_structure
    from utils.trend_classifier import update_trend_strength
    from core.market_state import OHLCBar
    state = MarketState()
    inst  = state.get(symbol)

    if len(bars) < 5:
        return

    # Seed 1m SMC
    inst.smc_1m = update_structure(bars, inst.smc_1m, timeframe="1m")

    # Seed 15m SMC by resampling 1m bars into calendar-aligned 15m bars
    bars_15m = _resample_to_15m(bars)
    if bars_15m:
        # Store for use by feed_handler
        inst.bars_15m = bars_15m[-20:]  # keep last 20 15m bars
        inst.smc_15m  = update_structure(bars_15m, inst.smc_15m, timeframe="15m")

    # Seed trend_classifier BOS count
    # This prevents the 10-min blind spot at open
    try:
        update_trend_strength(symbol)
        bos_count = getattr(inst.smc_15m, "bos_count_since_choch", 0)
        logger.info("SMC seeded %s: 1m_trend=%s 15m_trend=%s bos_count=%d",
                    symbol,
                    getattr(inst.smc_1m,  "trend", "?"),
                    getattr(inst.smc_15m, "trend", "?"),
                    bos_count)
    except Exception as e:
        logger.debug("SMC seed trend_classifier failed: %s", e)


def _resample_to_15m(bars_1m: list) -> list:
    """
    Resample 1m bars into CALENDAR-ALIGNED 15m bars.
    Alignment: 09:15, 09:30, 09:45, 10:00 ... (real market 15m candles).
    Rolling windows are NOT used — only completed 15m periods.
    """
    if not bars_1m:
        return []

    bars_15m = []
    bucket: list = []
    current_period = None

    for bar in bars_1m:
        ts = bar.timestamp
        # Compute 15m period start: floor to 15-min boundary
        period_minute = (ts.minute // 15) * 15
        period_start  = ts.replace(minute=period_minute, second=0, microsecond=0)

        if current_period is None:
            current_period = period_start

        if period_start == current_period:
            bucket.append(bar)
        else:
            # Close the completed period
            if bucket:
                bars_15m.append(OHLCBar(
                    open      = bucket[0].open,
                    high      = max(b.high for b in bucket),
                    low       = min(b.low  for b in bucket),
                    close     = bucket[-1].close,
                    volume    = sum(b.volume for b in bucket),
                    timestamp = current_period,
                ))
            bucket         = [bar]
            current_period = period_start

    # Don't append the incomplete final period — it's mid-candle
    return bars_15m


# ── Previous close ───────────────────────────────────────────────────────────

def _load_prev_close(dhan, symbol: str, sec_id: str) -> None:
    state = MarketState()
    inst  = state.get(symbol)
    today = date.today()
    from_date = today - timedelta(days=10)
    try:
        resp = dhan.historical_daily_data(
            security_id      = sec_id,
            exchange_segment = "NSE_FNO",
            instrument_type  = "FUTIDX",
            from_date        = from_date.strftime("%Y-%m-%d"),
            to_date          = today.strftime("%Y-%m-%d"),
            expiry_code      = 0,
        )
        if not resp or resp.get("status") != "success":
            return
        closes = resp.get("data", {}).get("close", [])
        if closes:
            inst.prev_close = float(closes[-1])
            logger.info("prev_close %s = %.2f", symbol, inst.prev_close)
    except Exception as exc:
        logger.debug("prev_close fetch failed for %s: %s", symbol, exc)


# ── FIX 6: Global bias from live pre-open LTP ───────────────────────────────

def _calculate_global_bias() -> None:
    """
    Compute opening macro bias from live index LTP vs prev_close.
    Called at 08:55 boot — index feed is already connected and streaming
    pre-open indicative prices.

    Bias scale: -0.25 (bearish) to +0.25 (bullish)
    Components:
      - NIFTY gap: weight 0.60  (primary market direction signal)
      - BANKNIFTY gap: weight 0.40  (banking sector adds confirmation)
    """
    state = MarketState()
    bias  = 0.0
    parts = []

    for sym, weight in (("NIFTY", 0.60), ("BANKNIFTY", 0.40)):
        inst = state.get(sym)
        prev = inst.prev_close

        # Use live LTP if available (feed connected), else warmup_bars last close
        ltp = inst.ltp
        if ltp <= 0 and inst.warmup_bars:
            ltp = inst.warmup_bars[-1].close
        if ltp <= 0 and inst.bars_1m:
            ltp = inst.bars_1m[-1].close

        if prev > 0 and ltp > 0:
            gap_pct = (ltp - prev) / prev
            contribution = gap_pct * weight
            bias += contribution
            parts.append(f"{sym} gap={gap_pct:+.2%} (×{weight})")

    state.global_bias = round(max(-0.25, min(0.25, bias)), 3)
    detail = " | ".join(parts) if parts else "no data"
    logger.info("Global Bias: %.3f  [%s]", state.global_bias, detail)


# ── Utilities ─────────────────────────────────────────────────────────────────

def _last_trading_day(d: date) -> date:
    """Walk back from d until Mon-Fri."""
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


# ── Bar cache writer (called by feed_handler on every bar close) ──────────────

def append_bar_to_cache(symbol: str, bar: OHLCBar) -> None:
    """
    FIX 5: Persist every completed bar to a daily CSV.
    Called from feed_handler._build_bar() after each bar close.
    Enables crash recovery — if engine restarts mid-session, load_from_cache()
    reads today's bars instead of yesterday's historical data.
    """
    os.makedirs(BARS_LOG_DIR, exist_ok=True)
    today = date.today().strftime("%Y-%m-%d")
    path  = os.path.join(BARS_LOG_DIR, f"bars_{today}_{symbol}.csv")
    write_header = not os.path.exists(path)
    try:
        with open(path, "a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["timestamp","open","high","low","close","volume"])
            if write_header:
                w.writeheader()
            w.writerow({
                "timestamp": bar.timestamp.isoformat(),
                "open":      bar.open,
                "high":      bar.high,
                "low":       bar.low,
                "close":     bar.close,
                "volume":    bar.volume,
            })
    except Exception as e:
        pass  # Non-critical — never block trading on cache write failure
