"""
backtest_engine.py — Bar-by-bar replay loop for the Dhan scalping backtest.

Orchestrates:
  1. Load data from data_fetcher
  2. For each trading day:
     a. Reset session state (regime, ORB, strategy states)
     b. Find next weekly expiry date (for option pricer DTE)
     c. Loop through 1-min bars 09:15–15:30
     d. Compute rolling indicators (ATR, RSI, EMA)
     e. Classify regime
     f. Run each enabled strategy's evaluate()
     g. Open positions via risk_simulator
     h. Update open positions (SL/T1/TSL checks)
     i. EOD force-close remaining
  3. Aggregate trades and daily P&L
"""
from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from typing import Dict, List, Optional

import pandas as pd

from backtest.data_fetcher import get_trading_dates
from backtest.option_pricer import OptionPricer
from backtest.regime_engine import (
    RegimeEngine, compute_atr, compute_rsi, compute_ema
)
from backtest.risk_simulator import RiskSimulator
import backtest.strategies.bt_orb      as bt_orb
import backtest.strategies.bt_vwap     as bt_vwap
import backtest.strategies.bt_ema      as bt_ema
import backtest.strategies.bt_mean_rev as bt_mean_rev
import backtest.strategies.bt_squeeze  as bt_squeeze
import backtest.strategies.bt_gamma_squeeze as bt_gamma_squeeze

logger = logging.getLogger("backtest_engine")

MARKET_OPEN  = "09:15"
MARKET_CLOSE = "15:30"


def _next_weekly_expiry(for_date: date, symbol: str) -> date:
    """
    Find the next weekly expiry after for_date.
    NIFTY weekly expiry is Tuesday (1). BANKNIFTY monthly expiry is Thursday (3).
    """
    expiry_weekday = 1 if symbol == "NIFTY" else 3  # Tue or Thu
    d = for_date
    while d.weekday() != expiry_weekday:
        d += timedelta(days=1)
    return d


def _df_to_bars(day_df: pd.DataFrame) -> List[dict]:
    """Convert a day's DataFrame to a list of bar dicts."""
    bars = []
    for _, row in day_df.iterrows():
        bars.append({
            "timestamp": row["timestamp"],
            "open":      float(row["open"]),
            "high":      float(row["high"]),
            "low":       float(row["low"]),
            "close":     float(row["close"]),
            "volume":    int(row["volume"]),
            "vwap":      float(row.get("vwap", row["close"])),
            "date":      row["date"],
        })
    return bars


def run_backtest(
    df:             pd.DataFrame,
    symbol:         str,
    enabled_strategies: List[str] = None,
    capital:        float = 100_000.0,
    atr_sl_mult:    float = 1.2,
    confidence_min: float = 0.05,
    concurrent_positions: bool = True,
) -> Dict:
    """
    Main backtest function.

    Args:
        df:                    DataFrame from data_fetcher.fetch_data()
        symbol:                "NIFTY" or "BANKNIFTY"
        enabled_strategies:    list of strategy names, e.g. ["ORB","VWAP","EMA"]
        capital:               starting capital in ₹
        atr_sl_mult:           ATR SL multiplier (override config default)
        confidence_min:        minimum confidence to open a position
        concurrent_positions:  if False, only 1 position at a time (per-strategy isolation)

    Returns:
        dict with keys: trades, daily_pnl, metrics
    """
    if enabled_strategies is None:
        enabled_strategies = ["ORB", "VWAP", "EMA", "MEAN_REV", "SQUEEZE", "GAMMA_SQUEEZE"]

    # Override config values passed in
    bt_orb.ATR_SL_MULTIPLIER      = atr_sl_mult
    bt_vwap.ATR_SL_MULTIPLIER     = atr_sl_mult
    bt_ema.ATR_SL_MULTIPLIER      = atr_sl_mult
    bt_mean_rev.ATR_SL_MULTIPLIER = min(atr_sl_mult, 1.0)  # mean-rev keeps tighter
    bt_squeeze.ATR_SL_MULTIPLIER  = atr_sl_mult

    all_trades: List[dict] = []
    daily_pnl:  List[dict] = []

    trading_dates = get_trading_dates(df)
    regime_engine = RegimeEngine()

    total_capital    = capital
    cumulative_pnl   = 0.0
    global_max_dd    = 0.0
    global_peak_eq   = capital

    for trade_date in trading_dates:
        day_df = df[df["date"] == trade_date].copy()
        if day_df.empty:
            continue

        day_bars = _df_to_bars(day_df)
        if not day_bars:
            continue

        # Find expiry for this date
        expiry = _next_weekly_expiry(trade_date, symbol)
        pricer = OptionPricer(symbol, expiry)

        # Per-day risk simulator (tracks intraday P&L)
        risk_sim = RiskSimulator(capital=total_capital + cumulative_pnl, symbol=symbol)
        regime_engine.reset()

        # Strategy session states
        strat_states = {
            "ORB":      bt_orb.new_session_state(),
            "VWAP":     bt_vwap.new_session_state(),
            "EMA":      bt_ema.new_session_state(),
            "MEAN_REV": bt_mean_rev.new_session_state(),
            "SQUEEZE":  bt_squeeze.new_session_state(),
            "GAMMA_SQUEEZE": bt_gamma_squeeze.new_session_state(),
        }

        # Rolling price series for indicators
        highs_all:  List[float] = []
        lows_all:   List[float] = []
        closes_all: List[float] = []

        day_closed_trades: List[dict] = []

        for bar_idx, bar in enumerate(day_bars):
            t = bar["timestamp"].time()
            highs_all.append(bar["high"])
            lows_all.append(bar["low"])
            closes_all.append(bar["close"])

            # Compute indicators
            atr = compute_atr(highs_all, lows_all, closes_all, 14)
            rsi = compute_rsi(closes_all, 14)

            # Regime
            regime, vix_proxy = regime_engine.update(highs_all, lows_all, closes_all)

            # Update open positions
            if risk_sim.open_positions:
                closed = risk_sim.update_positions(bar, pricer, atr)
                for c in closed:
                    c["exit_time"] = bar["timestamp"]
                    day_closed_trades.append(c)

            # Check concurrent limit
            if not concurrent_positions and len(risk_sim.open_positions) > 0:
                continue

            if risk_sim.is_kill_active():
                continue

            # Run each enabled strategy
            strategy_funcs = {
                "ORB":      (bt_orb.evaluate,      {"orb_state":  strat_states["ORB"]}),
                "VWAP":     (bt_vwap.evaluate,     {"vwap_state": strat_states["VWAP"]}),
                "EMA":      (bt_ema.evaluate,      {"ema_state":  strat_states["EMA"]}),
                "MEAN_REV": (bt_mean_rev.evaluate, {"mr_state":   strat_states["MEAN_REV"]}),
                "SQUEEZE":  (bt_squeeze.evaluate,  {"sq_state":   strat_states["SQUEEZE"]}),
                "GAMMA_SQUEEZE": (bt_gamma_squeeze.evaluate, {"gamma_state": strat_states["GAMMA_SQUEEZE"]}),
            }

            for strat_name in enabled_strategies:
                if strat_name not in strategy_funcs:
                    continue

                # Skip if this strategy already has an open position
                existing = [p for p in risk_sim.open_positions.values()
                            if p["strategy"] == strat_name]
                if existing:
                    continue

                fn, extra_kwargs = strategy_funcs[strat_name]
                try:
                    signal = fn(
                        bars       = day_bars,
                        bar_idx    = bar_idx,
                        symbol     = symbol,
                        regime     = regime,
                        vix_proxy  = vix_proxy,
                        pricer     = pricer,
                        atr        = atr,
                        rsi        = rsi,
                        **extra_kwargs,
                    )
                except Exception as e:
                    logger.debug("Strategy %s error at bar %d: %s", strat_name, bar_idx, e)
                    continue

                if signal is None:
                    continue

                if signal["confidence"] < confidence_min:
                    continue

                trade_id = risk_sim.open_position(signal)
                if trade_id:
                    logger.debug(
                        "%s [%s] | %s %s | entry=%.2f sl=%.2f t1=%.2f conf=%.3f",
                        trade_date, strat_name, symbol, signal["direction"],
                        signal["entry_prem"], signal["sl_prem"], signal["t1_prem"],
                        signal["confidence"],
                    )

        # EOD: force-close remaining positions
        if day_bars:
            last_bar = day_bars[-1]
            last_atr = compute_atr(
                [b["high"] for b in day_bars],
                [b["low"]  for b in day_bars],
                [b["close"] for b in day_bars],
                14,
            )
            eod_closed = risk_sim.force_close_all(last_bar, pricer, last_atr)
            for c in eod_closed:
                c["exit_time"] = last_bar["timestamp"]
            day_closed_trades.extend(eod_closed)

        # Accumulate
        all_trades.extend(day_closed_trades)
        day_pnl = sum(t["pnl"] for t in day_closed_trades)
        cumulative_pnl += day_pnl

        equity = total_capital + cumulative_pnl
        if equity > global_peak_eq:
            global_peak_eq = equity
        dd = global_peak_eq - equity
        if dd > global_max_dd:
            global_max_dd = dd

        daily_pnl.append({
            "date":           trade_date,
            "pnl":            round(day_pnl, 2),
            "cumulative_pnl": round(cumulative_pnl, 2),
            "equity":         round(equity, 2),
            "trades":         len(day_closed_trades),
            "regime_majority": regime,
        })

        logger.info(
            "%s | Trades=%d Day_PnL=₹%.0f Cumulative=₹%.0f",
            trade_date, len(day_closed_trades), day_pnl, cumulative_pnl
        )

    metrics = _compute_metrics(all_trades, daily_pnl, total_capital, global_max_dd)

    return {
        "trades":    all_trades,
        "daily_pnl": daily_pnl,
        "metrics":   metrics,
        "symbol":    symbol,
        "enabled_strategies": enabled_strategies,
    }


def _compute_metrics(
    trades:       List[dict],
    daily_pnl:    List[dict],
    capital:      float,
    max_drawdown: float,
) -> dict:
    if not trades:
        return {
            "total_trades": 0, "total_pnl": 0.0,
            "win_rate": 0.0, "profit_factor": 0.0,
            "sharpe": 0.0, "max_drawdown_pct": 0.0,
            "avg_hold_bars": 0.0, "sl_hit_rate": 0.0, "t1_hit_rate": 0.0,
        }

    total_pnl = sum(t["pnl"] for t in trades)
    winners   = [t for t in trades if t["pnl"] > 0]
    losers    = [t for t in trades if t["pnl"] <= 0]

    gross_profit = sum(t["pnl"] for t in winners)
    gross_loss   = abs(sum(t["pnl"] for t in losers)) or 1.0
    profit_factor = round(gross_profit / gross_loss, 2)
    win_rate      = round(len(winners) / len(trades) * 100, 1) if trades else 0.0

    sl_exits = ["hard_sl", "tsl_phase1", "tsl_phase2", "tsl_phase3", "tick_hard_sl"]
    sl_hits  = [t for t in trades if t.get("exit_reason", "") in sl_exits
                or (t.get("exit_reason", "") or "").startswith("tsl_")]
    t1_hits  = [t for t in trades if t.get("t1_hit", False)]
    sl_hit_rate = round(len(sl_hits) / len(trades) * 100, 1)
    t1_hit_rate = round(len(t1_hits) / len(trades) * 100, 1)

    avg_hold = round(sum(t.get("bars_held", 0) for t in trades) / len(trades), 1)

    # Sharpe ratio from daily returns
    daily_returns = [d["pnl"] / capital for d in daily_pnl]
    if len(daily_returns) > 1:
        import math
        mean_ret = sum(daily_returns) / len(daily_returns)
        variance = sum((r - mean_ret) ** 2 for r in daily_returns) / len(daily_returns)
        std_ret  = math.sqrt(variance) if variance > 0 else 1e-9
        sharpe   = round((mean_ret / std_ret) * math.sqrt(252), 2)
    else:
        sharpe = 0.0

    max_dd_pct = round(max_drawdown / capital * 100, 2)

    # Per-strategy breakdown
    strategies = set(t.get("strategy", "?") for t in trades)
    per_strategy = {}
    for strat in strategies:
        strat_trades = [t for t in trades if t.get("strategy") == strat]
        s_pnl     = sum(t["pnl"] for t in strat_trades)
        s_winners = [t for t in strat_trades if t["pnl"] > 0]
        per_strategy[strat] = {
            "trades":   len(strat_trades),
            "pnl":      round(s_pnl, 2),
            "win_rate": round(len(s_winners) / len(strat_trades) * 100, 1),
        }

    # Per-regime breakdown
    regimes = set(t.get("regime", "?") for t in trades)
    per_regime = {}
    for reg in regimes:
        reg_trades = [t for t in trades if t.get("regime") == reg]
        r_pnl = sum(t["pnl"] for t in reg_trades)
        r_win = [t for t in reg_trades if t["pnl"] > 0]
        per_regime[reg] = {
            "trades":   len(reg_trades),
            "pnl":      round(r_pnl, 2),
            "win_rate": round(len(r_win) / len(reg_trades) * 100, 1) if reg_trades else 0.0,
        }

    return {
        "total_trades":      len(trades),
        "total_pnl":         round(total_pnl, 2),
        "win_rate":          win_rate,
        "profit_factor":     profit_factor,
        "sharpe":            sharpe,
        "max_drawdown":      round(max_drawdown, 2),
        "max_drawdown_pct":  max_dd_pct,
        "avg_hold_bars":     avg_hold,
        "sl_hit_rate":       sl_hit_rate,
        "t1_hit_rate":       t1_hit_rate,
        "gross_profit":      round(gross_profit, 2),
        "gross_loss":        round(-gross_loss, 2),
        "per_strategy":      per_strategy,
        "per_regime":        per_regime,
    }
