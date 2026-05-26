"""
audit_logger.py — structured trade journal.
Writes every signal, fill, miss, and session summary to a daily JSONL file.
Feeds the rolling 20-session performance tracker.
"""
from __future__ import annotations
import json
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Any

from core.event_bus import bus, Topics, Event
from core.market_state import MarketState
from core.config import is_expiry_day
from core.session_manager import current_window
try:
    from utils.session_pnl_tracker import session_total_pnl as _tracker_pnl
    _HAS_TRACKER = True
except ImportError:
    _HAS_TRACKER = False

logger = logging.getLogger(__name__)
state = MarketState()

def _best_pnl() -> float:
    """Use session_pnl_tracker if available, else state.session_pnl.
    Tracker is more accurate on ghost-close days where broker closed
    positions before engine detected them.
    """
    tracker_val = _tracker_pnl() if _HAS_TRACKER else 0.0
    state_val   = state.session_pnl
    # Use whichever is non-zero; tracker preferred
    if abs(tracker_val) > 0.01:
        return tracker_val
    return state_val

LOG_DIR = Path("logs")

_today_file: Path = LOG_DIR / f"session_{datetime.now().strftime('%Y%m%d')}.jsonl"
_session_signals: list[dict] = []
_session_fills: list[dict] = []

_trade_snapshots: dict[str, dict] = {}
_trade_to_signal: dict[str, str] = {}


def _compute_trade_snapshot(sig: Any) -> dict:
    inst = state.get(sig.instrument)
    
    spread_pct = 0.0
    opt = inst.option_chain.get(sig.strike)
    if opt:
        if sig.direction == "CE" and opt.ce_bid > 0:
            spread_pct = (opt.ce_ask - opt.ce_bid) / opt.ce_bid
        elif sig.direction == "PE" and opt.pe_bid > 0:
            spread_pct = (opt.pe_ask - opt.pe_bid) / opt.pe_bid
            
    dist_vwap = 0.0
    if inst.vwap > 0:
        dist_vwap = abs(inst.ltp - inst.vwap) / inst.vwap

    now = datetime.now()
    
    return {
        "timestamp": now.isoformat(),
        "instrument": sig.instrument,
        "direction": sig.direction,
        "regime": state.regime,
        "obi": round(inst.obi, 3),
        "cum_delta": inst.cumulative_delta,
        "spread_pct": round(spread_pct, 5),
        "iv_percentile": round(inst.iv_percentile, 2),
        "distance_from_vwap": round(dist_vwap, 4),
        "supertrend_5m": inst.supertrend_5m_direction,
        "momentum_score": round(getattr(sig, "score_momentum", 0.0), 3),
        "breadth_score": round(getattr(sig, "score_breadth", 0.0), 3),
        "expiry_day": is_expiry_day(sig.instrument, now.date()),
        "time_window": current_window(),
        "signal_confidence": round(sig.confidence, 3),
        "entry_price": sig.entry_premium,
        "sl_price": sig.sl_premium,
        "t1_price": sig.t1_premium,
        "t2_price": sig.t2_premium,
        "outcome": "PENDING"
    }


def _write(record: dict) -> None:
    record["ts"] = datetime.now().isoformat()
    with open(_today_file, "a", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")


async def on_signal(event: Event) -> None:
    sig = event.payload
    rec = {
        "event":       "signal",
        "strategy":    sig.strategy_id,
        "instrument":  sig.instrument,
        "direction":   sig.direction,
        "confidence":  sig.confidence,
        "entry_prem":  sig.entry_premium,
        "sl_prem":     sig.sl_premium,
        "t1_prem":     sig.t1_premium,
        "t2_prem":     sig.t2_premium,
        "strike":      sig.strike,
        "regime":      state.regime,
        "vix":         state.vix,
        "notes":       sig.notes,
    }
    _session_signals.append(rec)
    _write(rec)
    
    if hasattr(sig, 'signal_id'):
        _trade_snapshots[sig.signal_id] = _compute_trade_snapshot(sig)


async def on_fill(event: Event) -> None:
    p = event.payload
    sig = p.get("signal")
    rec = {
        "event":       "fill",
        "trade_id":    p.get("trade_id"),
        "strategy":    sig.strategy_id if sig else "",
        "instrument":  sig.instrument if sig else "",
        "direction":   sig.direction if sig else "",
        "fill_price":  p.get("fill_price"),
        "lots":        sig.final_lots if sig else 0,
        "lot_size":    sig.lot_size if sig else 0,
        "vix_at_fill": state.vix,
        "regime":      state.regime,
    }
    _session_fills.append(rec)
    _write(rec)

    trade_id = p.get("trade_id")
    if trade_id and sig and hasattr(sig, 'signal_id'):
        _trade_to_signal[trade_id] = sig.signal_id


async def on_session_event(event: Event) -> None:
    action = event.payload.get("action")
    trade_id = event.payload.get("trade_id", "")
    reason = event.payload.get("reason", "")
    
    if action in ("close_position", "trade_exited", "force_exit"):
        _write({
            "event":    action,
            "trade_id": trade_id,
            "reason":   reason,
            "pnl":      _best_pnl(),
        })
        
        sig_id = _trade_to_signal.get(trade_id)
        if sig_id and sig_id in _trade_snapshots:
            rsn = reason.lower()
            if "t1" in rsn or "t2" in rsn or "target" in rsn or "profit" in rsn:
                _trade_snapshots[sig_id]["outcome"] = "WIN"
            elif "sl" in rsn or "stop" in rsn:
                _trade_snapshots[sig_id]["outcome"] = "LOSS"
            else:
                _trade_snapshots[sig_id]["outcome"] = "SCRATCH"
                
    elif action == "window_change":
        _write({
            "event":  "window_change",
            "window": event.payload.get("window"),
        })


async def on_kill_switch(event: Event) -> None:
    _write({
        "event":      "kill_switch",
        "reason":     event.payload.get("reason"),
        "session_pnl": _best_pnl(),
    })
    _write_session_summary()


def _parse_daily_csv(symbol: str) -> dict:
    """Parses daily bars CSV file to extract market metrics without external deps."""
    date_str = datetime.now().strftime("%Y-%m-%d")
    csv_file = LOG_DIR / f"bars_{date_str}_{symbol}.csv"
    if not csv_file.exists():
        files = sorted(LOG_DIR.glob(f"bars_*_{symbol}.csv"))
        if files:
            csv_file = files[-1]
        else:
            return {}
            
    try:
        with open(csv_file, "r", encoding="utf-8") as f:
            lines = f.readlines()
        if len(lines) < 2:
            return {}
            
        header = lines[0].strip().split(",")
        # Find index for open, high, low, close, volume
        idx_open = header.index("open")
        idx_high = header.index("high")
        idx_low = header.index("low")
        idx_close = header.index("close")
        idx_vol = header.index("volume")
        
        rows = []
        for line in lines[1:]:
            parts = line.strip().split(",")
            if len(parts) >= len(header):
                rows.append(parts)
        if not rows:
            return {}
            
        open_val = float(rows[0][idx_open])
        close_val = float(rows[-1][idx_close])
        high_val = max(float(r[idx_high]) for r in rows)
        low_val = min(float(r[idx_low]) for r in rows)
        total_vol = sum(int(float(r[idx_vol])) for r in rows)
        
        ret_pct = ((close_val - open_val) / open_val) * 100
        rng_pct = ((high_val - low_val) / low_val) * 100
        
        return {
            "file_used": csv_file.name,
            "open": round(open_val, 2),
            "high": round(high_val, 2),
            "low": round(low_val, 2),
            "close": round(close_val, 2),
            "return_pct": round(ret_pct, 3),
            "range_pct": round(rng_pct, 3),
            "volume": total_vol
        }
    except Exception as exc:
        logger.warning("Error parsing daily CSV %s: %s", csv_file, exc)
        return {}


def _generate_ai_report() -> None:
    wins, losses, scratches, misses = 0, 0, 0, 0
    regime_pnl = {}
    executed_trades = []
    
    # 1. Process trade snapshots and identify executed trades
    for sig_id, snap in _trade_snapshots.items():
        if snap["outcome"] in ("PENDING", "FILLED"):
            snap["outcome"] = "MISS"
            
        out = snap["outcome"]
        if out in ("WIN", "LOSS", "SCRATCH"):
            executed_trades.append(snap)
            if out == "WIN": wins += 1
            elif out == "LOSS": losses += 1
            elif out == "SCRATCH": scratches += 1
        elif out == "MISS":
            misses += 1
            
        regime = snap["regime"]
        if out == "WIN":
            regime_pnl[regime] = regime_pnl.get(regime, 0) + 1
        elif out == "LOSS":
            regime_pnl[regime] = regime_pnl.get(regime, 0) - 1
            
    total_trades = wins + losses + scratches
    win_rate = (wins / total_trades * 100) if total_trades > 0 else 0
    
    best_regime = max(regime_pnl.items(), key=lambda x: x[1])[0] if regime_pnl else "N/A"
    worst_regime = min(regime_pnl.items(), key=lambda x: x[1])[0] if regime_pnl else "N/A"
    
    # 2. Parse index performance
    nifty_perf = _parse_daily_csv("NIFTY")
    banknifty_perf = _parse_daily_csv("BANKNIFTY")
    
    # 3. Build rich text report
    report = []
    report.append("==============================================================")
    report.append("                      DAILY AI PERFORMANCE REPORT             ")
    report.append("==============================================================")
    report.append(f"Date Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    report.append(f"Session P&L   : ₹{_best_pnl():.2f}")
    report.append(f"Current Regime: {state.regime}")
    report.append("--------------------------------------------------------------")
    report.append("1. TRADING STATISTICS")
    report.append("--------------------------------------------------------------")
    report.append(f"Total Executed Trades: {total_trades}")
    report.append(f"Win Rate             : {win_rate:.1f}%")
    report.append(f"Wins: {wins} | Losses: {losses} | Scratches: {scratches} | Missed Fills: {misses}")
    report.append(f"Best Performing Regime : {best_regime}")
    report.append(f"Worst Performing Regime: {worst_regime}")
    report.append("")
    report.append("--------------------------------------------------------------")
    report.append("2. EXECUTED TRADES DETAIL")
    report.append("--------------------------------------------------------------")
    if not executed_trades:
        report.append("No executed trades today.")
    else:
        report.append(f"{'Time':<20} | {'Instrument':<10} | {'Dir':<3} | {'Entry':<6} | {'SL':<6} | {'T1':<6} | {'T2':<6} | {'Outcome':<7} | {'Regime':<8}")
        report.append("-" * 90)
        for t in executed_trades:
            ts_short = t['timestamp'][:19].replace('T', ' ')
            report.append(f"{ts_short:<20} | {t['instrument']:<10} | {t['direction']:<3} | {t['entry_price']:<6.2f} | {t['sl_price']:<6.2f} | {t['t1_price']:<6.2f} | {t['t2_price']:<6.2f} | {t['outcome']:<7} | {t['regime']:<8}")
    report.append("")
    report.append("--------------------------------------------------------------")
    report.append("3. INDEX BENCHMARK & MARKET PERFORMANCE")
    report.append("--------------------------------------------------------------")
    
    for name, perf in [("NIFTY 50", nifty_perf), ("NIFTY BANK", banknifty_perf)]:
        report.append(f"[{name}]")
        if not perf:
            report.append("  No daily bar CSV data found.")
        else:
            report.append(f"  Source File     : {perf['file_used']}")
            report.append(f"  Open            : {perf['open']:.2f}")
            report.append(f"  High            : {perf['high']:.2f}")
            report.append(f"  Low             : {perf['low']:.2f}")
            report.append(f"  Close           : {perf['close']:.2f}")
            report.append(f"  Daily Return    : {perf['return_pct']:+.3f}%")
            report.append(f"  Intraday Range  : {perf['range_pct']:.3f}% (High to Low)")
            report.append(f"  Total 1m Volume : {perf['volume']:,}")
        report.append("")
        
    report.append("--------------------------------------------------------------")
    report.append("4. STRATEGY REFLECTION & ACTIONS")
    report.append("--------------------------------------------------------------")
    if total_trades > 0:
        if win_rate < 40:
            report.append("  * Alert: Win rate is below 40%. The strategy is experiencing higher tail-risk.")
            report.append("  * Action: Review the current market regime. Consider tightening regime-switch thresholds.")
        else:
            report.append("  * Insight: Win rate is healthy. Current regime settings align well with price structure.")
            
        if misses > 0:
            report.append(f"  * Gap Identified: Detected {misses} missed fills due to spread/slippage.")
            report.append("  * Action: Adjust OCO price quantization or entry buffer distance to minimize slippage on breakouts.")
    else:
        report.append("  * Observation: No trades executed today. Volatility compression thresholds or regime gating was tight.")
        report.append("  * Action: Monitor regime transition triggers to ensure early detection of breakout setups.")

    if nifty_perf and banknifty_perf:
        n_rng = nifty_perf['range_pct']
        b_rng = banknifty_perf['range_pct']
        if abs(n_rng - b_rng) > 1.0:
            more_volatile = "BANKNIFTY" if b_rng > n_rng else "NIFTY"
            report.append(f"  * Market Structure: {more_volatile} exhibited significantly higher volatility today.")
            report.append("  * Recommendation: Scale sizing dynamically between indices to prioritize lower-beta stability.")

    report.append("==============================================================")
    
    ai_report_file = LOG_DIR / f"ai_report_{datetime.now().strftime('%Y%m%d')}.txt"
    with open(ai_report_file, "w", encoding="utf-8") as f:
        f.write("\n".join(report))
        
    snapshots_file = LOG_DIR / f"trade_snapshots_{datetime.now().strftime('%Y%m%d')}.jsonl"
    with open(snapshots_file, "w", encoding="utf-8") as f:
        for snap in _trade_snapshots.values():
            f.write(json.dumps(snap) + "\n")

    logger.info("Daily AI Report and Snapshots generated.")


def _write_session_summary() -> None:
    total_signals = len(_session_signals)
    total_fills   = len(_session_fills)
    summary = {
        "event":          "session_summary",
        "date":           datetime.now().strftime("%Y-%m-%d"),
        "total_signals":  total_signals,
        "total_fills":    total_fills,
        "fill_rate":      round(total_fills / total_signals, 3) if total_signals else 0,
        "session_pnl":    round(_best_pnl(), 2),
        "regime_at_end":  state.regime,
        "vix_at_end":     state.vix,
        "signals_by_strategy": _count_by("strategy", _session_signals),
        "fills_by_strategy":   _count_by("strategy", _session_fills),
    }
    _write(summary)
    logger.info("Session summary written: P&L=₹%.2f fills=%d", _best_pnl(), total_fills)
    _generate_ai_report()


def _count_by(key: str, records: list[dict]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for r in records:
        k = r.get(key, "unknown")
        counts[k] = counts.get(k, 0) + 1
    return counts


def write_summary_at_close() -> None:
    _write_session_summary()


def register() -> None:
    LOG_DIR.mkdir(exist_ok=True)
    bus.subscribe(Topics.SIGNAL,        on_signal)
    bus.subscribe(Topics.ORDER_FILL,    on_fill)
    bus.subscribe(Topics.SESSION_EVENT, on_session_event)
    bus.subscribe(Topics.KILL_SWITCH,   on_kill_switch)
    logger.info("AuditLogger registered")
