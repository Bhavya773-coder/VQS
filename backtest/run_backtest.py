"""
run_backtest.py — CLI entry point for the Dhan Scalping Engine backtester.

Usage examples:
  # Basic 20-day backtest on NIFTY with all strategies
  python backtest/run_backtest.py

  # Specific symbol + days + strategies
  python backtest/run_backtest.py --symbol BANKNIFTY --days 10 --strategies ORB,VWAP,EMA

  # Parameter sweep on ATR SL multiplier
  python backtest/run_backtest.py --sweep-atr-sl "1.0,1.2,1.5,2.0"

  # Combined sweep: ATR SL × confidence threshold
  python backtest/run_backtest.py --sweep-atr-sl "1.0,1.2,1.5" --sweep-confidence "0.05,0.10,0.15"

  # Force re-download cached data
  python backtest/run_backtest.py --refresh

  # Open report in browser after run
  python backtest/run_backtest.py --open-report
"""
from __future__ import annotations

import argparse
import itertools
import json
import logging
import os
import sys
from pathlib import Path

# Ensure the project root is on sys.path
sys.path.insert(0, str(Path(__file__).parent.parent))

from dotenv import load_dotenv
load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)-20s | %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("run_backtest")


def build_dhan_client():
    """Instantiate a Dhan API client using .env credentials."""
    from dhanhq import dhanhq as DhanHQ
    client_id = os.getenv("DHAN_CLIENT_ID", "")
    api_token  = os.getenv("DHAN_API_TOKEN", "")
    if not client_id or not api_token:
        logger.error(
            "DHAN_CLIENT_ID and DHAN_API_TOKEN must be set in .env\n"
            "Run:  python update_token.py  to refresh your token first."
        )
        sys.exit(1)
    return DhanHQ(client_id, api_token)


def parse_args():
    p = argparse.ArgumentParser(
        description="Dhan Scalping Engine — Backtesting CLI",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    p.add_argument("--symbol",    default="NIFTY",
                   choices=["NIFTY", "BANKNIFTY"],
                   help="Instrument to backtest (default: NIFTY)")
    p.add_argument("--days",      type=int, default=20,
                   help="Number of trading days to backtest (default: 20)")
    p.add_argument("--strategies", default="ORB,VWAP,EMA,MEAN_REV,SQUEEZE,GAMMA_SQUEEZE",
                   help="Comma-separated strategy names (default: all 6)")
    p.add_argument("--capital",   type=float, default=100_000.0,
                   help="Starting capital in ₹ (default: 100000)")
    p.add_argument("--atr-sl-mult", type=float, default=1.2,
                   help="ATR SL multiplier (default: 1.2)")
    p.add_argument("--confidence-min", type=float, default=0.05,
                   help="Minimum signal confidence to enter (default: 0.05)")
    p.add_argument("--no-concurrent", action="store_true",
                   help="Disable concurrent positions (one at a time per strategy)")
    p.add_argument("--refresh",   action="store_true",
                   help="Re-download data from Dhan API (bypass cache)")
    p.add_argument("--open-report", action="store_true",
                   help="Open HTML report in browser after completion")

    # Parameter sweep flags
    p.add_argument("--sweep-atr-sl",
                   help="Comma-separated ATR SL multipliers to sweep e.g. '1.0,1.2,1.5'")
    p.add_argument("--sweep-confidence",
                   help="Comma-separated confidence thresholds to sweep e.g. '0.05,0.10,0.15'")

    return p.parse_args()


def run_single(
    dhan, df, symbol, strategies, capital, atr_sl_mult, confidence_min, concurrent
) -> dict:
    from backtest.backtest_engine import run_backtest
    from backtest.reporter import generate

    logger.info(
        "Running backtest: %s | strategies=%s | capital=₹%.0f | "
        "atr_sl=%.2f | conf_min=%.2f",
        symbol, strategies, capital, atr_sl_mult, confidence_min,
    )

    results = run_backtest(
        df                   = df,
        symbol               = symbol,
        enabled_strategies   = strategies,
        capital              = capital,
        atr_sl_mult          = atr_sl_mult,
        confidence_min       = confidence_min,
        concurrent_positions = concurrent,
    )

    generate(results)
    return results


def print_summary(results: dict) -> None:
    m = results["metrics"]
    print("\n" + "=" * 60)
    print(f"  BACKTEST RESULTS - {results['symbol']}")
    print("=" * 60)
    print(f"  Total Trades    : {m['total_trades']}")
    print(f"  Total P&L       : Rs.{m['total_pnl']:,.2f}")
    print(f"  Win Rate        : {m['win_rate']:.1f}%")
    print(f"  Profit Factor   : {m['profit_factor']:.2f}x")
    print(f"  Sharpe Ratio    : {m['sharpe']:.2f}")
    print(f"  Max Drawdown    : Rs.{m['max_drawdown']:,.0f} ({m['max_drawdown_pct']:.1f}%)")
    print(f"  T1 Hit Rate     : {m['t1_hit_rate']:.1f}%")
    print(f"  SL Hit Rate     : {m['sl_hit_rate']:.1f}%")
    print(f"  Avg Hold (bars) : {m['avg_hold_bars']:.1f}")
    print()
    print("  -- Per Strategy --")
    for s, v in m.get("per_strategy", {}).items():
        print(f"    {s:<12} Trades={v['trades']:3d}  P&L=Rs.{v['pnl']:>10,.0f}  Win={v['win_rate']:.1f}%")
    print()
    print("  -- Per Regime --")
    for r, v in m.get("per_regime", {}).items():
        print(f"    {r:<10} Trades={v['trades']:3d}  P&L=Rs.{v['pnl']:>10,.0f}  Win={v['win_rate']:.1f}%")
    print("=" * 60)
    print(f"  Reports: backtest/reports/")
    print("=" * 60 + "\n")


def run_sweep(dhan, df, symbol, strategies, capital, concurrent, sweep_params) -> None:
    """Run grid sweep over parameter combinations and print ranked table."""
    atr_values  = sweep_params.get("atr_sl", [1.2])
    conf_values = sweep_params.get("confidence", [0.05])
    combos      = list(itertools.product(atr_values, conf_values))

    print(f"\nParameter sweep: {len(combos)} combinations\n")
    print(f"{'ATR_SL':>8}  {'Conf':>6}  {'Trades':>7}  {'PnL':>10}  {'WinRate':>8}  {'Sharpe':>7}  {'MaxDD%':>7}")
    print("-" * 65)

    sweep_results = []

    for atr_sl, conf in combos:
        from backtest.backtest_engine import run_backtest
        results = run_backtest(
            df                   = df,
            symbol               = symbol,
            enabled_strategies   = strategies,
            capital              = capital,
            atr_sl_mult          = atr_sl,
            confidence_min       = conf,
            concurrent_positions = concurrent,
        )
        m = results["metrics"]
        sweep_results.append((atr_sl, conf, m))
        print(
            f"{atr_sl:>8.2f}  {conf:>6.2f}  {m['total_trades']:>7d}  "
            f"Rs.{m['total_pnl']:>8,.0f}  {m['win_rate']:>7.1f}%  "
            f"{m['sharpe']:>7.2f}  {m['max_drawdown_pct']:>6.1f}%"
        )

    # Rank by Sharpe
    print("\n-- Top 3 by Sharpe Ratio --")
    ranked = sorted(sweep_results, key=lambda x: x[2]["sharpe"], reverse=True)[:3]
    for rank, (atr_sl, conf, m) in enumerate(ranked, 1):
        print(f"  #{rank}  ATR_SL={atr_sl:.2f}  Conf={conf:.2f}  "
              f"Sharpe={m['sharpe']:.2f}  PnL=Rs.{m['total_pnl']:,.0f}")

    # Save sweep results
    sweep_path = Path(__file__).parent / "reports" / "sweep_results.json"
    sweep_path.parent.mkdir(exist_ok=True)
    with open(sweep_path, "w") as f:
        json.dump([
            {"atr_sl": a, "confidence": c, "metrics": m}
            for a, c, m in sweep_results
        ], f, indent=2, default=str)
    print(f"\nSweep results saved to {sweep_path}\n")


def main():
    args = parse_args()

    strategies = [s.strip().upper() for s in args.strategies.split(",") if s.strip()]
    valid = {"ORB", "VWAP", "EMA", "MEAN_REV", "SQUEEZE", "GAMMA_SQUEEZE"}
    for s in strategies:
        if s not in valid:
            logger.error("Unknown strategy: %s. Valid: %s", s, valid)
            sys.exit(1)

    logger.info("Connecting to Dhan API...")
    dhan = build_dhan_client()

    logger.info("Fetching %d days of 1-min data for %s...", args.days, args.symbol)
    from backtest.data_fetcher import fetch_data
    df = fetch_data(dhan, args.symbol, num_days=args.days, refresh=args.refresh)

    is_sweep = args.sweep_atr_sl or args.sweep_confidence

    if is_sweep:
        sweep_params = {
            "atr_sl":     [float(x) for x in args.sweep_atr_sl.split(",")]
                           if args.sweep_atr_sl else [args.atr_sl_mult],
            "confidence": [float(x) for x in args.sweep_confidence.split(",")]
                           if args.sweep_confidence else [args.confidence_min],
        }
        run_sweep(
            dhan, df, args.symbol, strategies,
            args.capital, not args.no_concurrent, sweep_params
        )
    else:
        results = run_single(
            dhan, df, args.symbol, strategies,
            args.capital, args.atr_sl_mult, args.confidence_min,
            not args.no_concurrent,
        )
        print_summary(results)

        if args.open_report:
            import subprocess, platform
            report_path = str(Path(__file__).parent / "reports" / "backtest_report.html")
            if platform.system() == "Darwin":
                subprocess.run(["open", report_path])
            elif platform.system() == "Linux":
                subprocess.run(["xdg-open", report_path])
            else:
                subprocess.run(["start", report_path], shell=True)


if __name__ == "__main__":
    main()
