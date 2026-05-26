"""
risk_simulator.py — Replicates risk_engine.py logic for backtesting.

Handles:
  - Lot sizing (risk_budget / sl_points × lot_size)
  - Daily drawdown kill gate
  - Step-Lock TSL ladder (5% steps, lock gain-3%)
  - T1 partial exit (50%)
  - Hard SL hit
  - Max hold bars timer
  - Hard exit at 15:20
"""
from __future__ import annotations

import logging
from datetime import time
from typing import Dict, List, Optional

logger = logging.getLogger("risk_simulator")

# ── Config ────────────────────────────────────────────────────────────────────
TOTAL_CAPITAL:          float = 100_000.0
RISK_PCT_PER_TRADE:     float = 0.010
RISK_PCT_TRADE_2:       float = 0.005
DAILY_DRAWDOWN_KILL_PCT: float = 0.025

LOT_SIZES = {"NIFTY": 65, "BANKNIFTY": 30}

MAX_HOLD_BARS = {
    "ORB":      20,
    "VWAP":     15,
    "EMA":      20,
    "MEAN_REV": 25,
    "SQUEEZE":  20,
    "GAMMA_SQUEEZE": 10,
}

HARD_EXIT_TIME = time(15, 20)

MIN_SL_PREMIUM = 0.50  # Floor to avoid negative SL


class RiskSimulator:
    """
    Manages position lifecycle for the backtest. One instance per session/symbol.
    """

    def __init__(self, capital: float = TOTAL_CAPITAL, symbol: str = "NIFTY"):
        self.capital        = capital
        self.symbol         = symbol
        self.lot_size       = LOT_SIZES.get(symbol, 75)
        self.session_pnl    = 0.0
        self.peak_equity    = capital
        self.max_drawdown   = 0.0
        self.kill_active    = False
        self.open_positions: Dict[str, dict] = {}
        self._trade_counter = 0

    # ── Kill switch check ──────────────────────────────────────────────────────

    def is_kill_active(self) -> bool:
        loss = abs(min(self.session_pnl, 0.0))
        if loss >= self.capital * DAILY_DRAWDOWN_KILL_PCT:
            self.kill_active = True
        return self.kill_active

    # ── Position opening ──────────────────────────────────────────────────────

    def open_position(self, signal: dict) -> Optional[str]:
        """
        Size and open a position. Returns trade_id or None if rejected.
        """
        if self.is_kill_active():
            return None

        open_count  = len(self.open_positions)
        risk_budget = self.capital * RISK_PCT_PER_TRADE if open_count == 0 \
                      else self.capital * RISK_PCT_TRADE_2

        entry_prem = signal["entry_prem"]
        sl_prem    = max(signal["sl_prem"], MIN_SL_PREMIUM)
        sl_points  = entry_prem - sl_prem

        if sl_points <= 0:
            logger.debug("Zero SL — rejected signal %s", signal["strategy"])
            return None

        raw_lots  = max(1, round(risk_budget / (sl_points * self.lot_size)))
        final_lots = max(1, round(raw_lots * signal["confidence"]))
        if signal["strategy"] == "GAMMA_SQUEEZE":
            final_lots = min(final_lots, 2)

        self._trade_counter += 1
        trade_id = f"{signal['strategy']}_{self.symbol}_{self._trade_counter:04d}"

        self.open_positions[trade_id] = {
            "trade_id":       trade_id,
            "signal":         signal,
            "entry_prem":     entry_prem,
            "sl_prem":        sl_prem,
            "hard_sl":        sl_prem,
            "t1_prem":        signal["t1_prem"],
            "t2_prem":        signal["t2_prem"],
            "tsl_level":      sl_prem,
            "peak_premium":   entry_prem,
            "phase":          0,
            "t1_hit":         False,
            "lots":           final_lots,
            "remaining_lots": final_lots,
            "bars_held":      0,
            "strategy":       signal["strategy"],
            "direction":      signal["direction"],
            "strike":         signal["strike"],
            "entry_time":     signal["timestamp"],
            "exit_time":      None,
            "exit_prem":      None,
            "exit_reason":    None,
            "pnl":            0.0,
        }
        return trade_id

    # ── Bar-by-bar position update ────────────────────────────────────────────

    def update_positions(
        self,
        bar: dict,
        pricer,
        current_atr: float,
    ) -> List[dict]:
        """
        Run SL/T1/TSL/MaxHold/HardExit logic for all open positions.
        Returns list of closed trade dicts.
        """
        now  = bar["timestamp"]
        t    = now.time()
        ltp  = bar["close"]
        closed_trades = []

        for trade_id in list(self.open_positions.keys()):
            pos = self.open_positions[trade_id]
            pos["bars_held"] += 1

            # Current option premium via Black-Scholes
            opt_prem = pricer.current_premium(
                underlying   = ltp,
                strike       = pos["strike"],
                direction    = pos["direction"],
                current_date = now,
                atr          = current_atr,
            )
            if opt_prem <= 0:
                opt_prem = pos["entry_prem"]

            if opt_prem > pos["peak_premium"]:
                pos["peak_premium"] = opt_prem

            # Hard exit at 15:20
            if t >= HARD_EXIT_TIME:
                closed = self._close(trade_id, opt_prem, "hard_exit_time")
                closed_trades.append(closed)
                continue

            # Max hold timer
            max_hold = MAX_HOLD_BARS.get(pos["strategy"], 20)
            if pos["bars_held"] >= max_hold:
                closed = self._close(trade_id, opt_prem, "max_hold")
                closed_trades.append(closed)
                continue

            # T2 exit (for GAMMA_SQUEEZE runner)
            if pos["strategy"] == "GAMMA_SQUEEZE" and pos["t1_hit"] and opt_prem >= pos["t2_prem"]:
                closed = self._close(trade_id, pos["t2_prem"], "t2_target")
                closed_trades.append(closed)
                continue

            # T1 partial exit (60% exit for GAMMA_SQUEEZE, 50% for others)
            if not pos["t1_hit"] and opt_prem >= pos["t1_prem"]:
                pos["t1_hit"]         = True
                if pos["strategy"] == "GAMMA_SQUEEZE":
                    pos["remaining_lots"] = max(1, pos["lots"] - max(1, round(pos["lots"] * 0.60)))
                    half_lots             = pos["lots"] - pos["remaining_lots"]
                    t1_pnl                = (pos["t1_prem"] - pos["entry_prem"]) * half_lots * self.lot_size
                    self.session_pnl     += t1_pnl
                    pos["hard_sl"]        = pos["entry_prem"] * 1.10
                    pos["tsl_level"]      = pos["entry_prem"] * 1.10
                    pos["phase"]          = 2
                    logger.debug("GAMMA_SQUEEZE T1 hit %s | partial pnl=%.2f | SL snapped to ₹%.2f", 
                                 trade_id, t1_pnl, pos["hard_sl"])
                else:
                    pos["remaining_lots"] = max(1, pos["remaining_lots"] // 2)
                    half_lots  = pos["lots"] - pos["remaining_lots"]
                    t1_pnl     = (pos["t1_prem"] - pos["entry_prem"]) * half_lots * self.lot_size
                    self.session_pnl += t1_pnl
                    logger.debug("T1 hit %s | partial pnl=%.2f", trade_id, t1_pnl)

            # Step-Lock TSL Ladder
            if pos["strategy"] != "GAMMA_SQUEEZE":
                entry_prem = pos["entry_prem"]
                profit_pct = (opt_prem - entry_prem) / entry_prem if entry_prem > 0 else 0.0

                if profit_pct >= 0.05:
                    current_step = int(profit_pct / 0.05)
                    lock_pct     = (current_step * 0.05) - 0.03
                    new_tsl      = entry_prem * (1 + lock_pct)
                    if new_tsl > pos["tsl_level"]:
                        pos["tsl_level"] = new_tsl
                        pos["phase"]     = current_step

            # SL check
            phase = pos["phase"]
            sl_level = pos["hard_sl"] if phase == 0 else pos["tsl_level"]

            if opt_prem <= sl_level:
                reason = "hard_sl" if phase == 0 else f"tsl_phase{phase}"
                closed = self._close(trade_id, max(opt_prem, sl_level - 0.01), reason)
                closed_trades.append(closed)

        return closed_trades

    # ── Close position ─────────────────────────────────────────────────────────

    def _close(self, trade_id: str, exit_prem: float, reason: str) -> dict:
        pos = self.open_positions.pop(trade_id)
        pos["exit_prem"]   = exit_prem
        pos["exit_reason"] = reason
        pos["exit_time"]   = None   # will be set by caller

        # P&L: remaining lots only (T1 portion already booked)
        entry_prem = pos["entry_prem"]
        remaining  = pos["remaining_lots"]
        pnl        = (exit_prem - entry_prem) * remaining * self.lot_size
        pos["pnl"] = round(pnl, 2)
        self.session_pnl += pnl

        # Track max drawdown
        equity = self.capital + self.session_pnl
        if equity > self.peak_equity:
            self.peak_equity = equity
        dd = self.peak_equity - equity
        if dd > self.max_drawdown:
            self.max_drawdown = dd

        logger.debug("Closed %s | exit=%.2f reason=%s pnl=%.2f", trade_id, exit_prem, reason, pnl)
        return pos

    def force_close_all(self, bar: dict, pricer, atr: float) -> List[dict]:
        """EOD force-close all remaining positions."""
        ltp = bar["close"]
        closed = []
        for trade_id in list(self.open_positions.keys()):
            pos = self.open_positions[trade_id]
            opt_prem = pricer.current_premium(
                ltp, pos["strike"], pos["direction"], bar["timestamp"], atr
            )
            if opt_prem <= 0:
                opt_prem = pos["entry_prem"]
            closed.append(self._close(trade_id, opt_prem, "eod_squareoff"))
        return closed

    def reset_session(self):
        """Call at start of each new trading day."""
        self.session_pnl = 0.0
        self.kill_active = False
        self.open_positions.clear()
