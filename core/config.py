"""
config.py — central configuration for the Dhan scalping engine.
Version: v13  (2026-05-22 postmortem + institutional architecture integration)

This file is a declaration of thresholds and limits only.
No logic, no multi-bar interpretation, no mode-switching.

v13 integration changes (from institutional spec doc):
  - CPU affinity maps for i9-13900K core layout (P-Cores 0-7, E-Cores 8-23 [physical]).
    Logical thread layout: 0-15 = P-Core HT pairs, 16-31 = E-Cores.
    Affinity is advisory — applied at boot via psutil; never blocks on failure.
  - STRIKES_COUNT_PER_CHAIN: pre-allocated numpy matrix dimension (31 strikes).
  - Server-side OCO fractional constants preserved alongside SL_PREMIUM_PCT
    so risk_engine can select whichever path is active per trade.
  - All v11/v12 constants and helpers preserved; nothing removed.
  - SL_PREMIUM_PCT tightened: TRENDING/SPIKE 0.10→0.075 (postmortem fix).
  - MAX_SL_PREMIUM_PCT: 0.12→0.10 (postmortem fix).
  - ENTRY_SCORE_THRESHOLD: 5→6, DELTA_SCORE_STRONG_PE: 400 (funnel v15).

AUTHORITATIVE TSL FRAMEWORK: Hard-Floor Milestone Ladder
  All previous TSL systems (step-lock, three-zone) are superseded.
  Deprecated constants are isolated at the bottom of this file.
  Nothing in risk_engine.py references the deprecated block.
"""
import os
from datetime import time, date
from dotenv import load_dotenv

load_dotenv()

DHAN_CLIENT_ID: str = os.getenv("DHAN_CLIENT_ID", "")
DHAN_API_TOKEN: str = os.getenv("DHAN_API_TOKEN", "")
if not DHAN_CLIENT_ID:
    raise EnvironmentError("DHAN_CLIENT_ID must be set in .env")

PAPER_TRADE: bool = os.getenv("PAPER_TRADE", "true").lower() == "true"

# ── Hardware CPU Affinity Maps (i9-13900K) ────────────────────────────────────
# i9-13900K: 8 P-Cores (HT → logical threads 0-15), 16 E-Cores (threads 16-31).
# These are advisory — applied via psutil at boot. Engine continues if pinning fails.
# Spec doc aligns with: P-Core 0 HT=ingestion, P-Cores 1-2 HT=analytics,
# P-Core 3 HT=execution, E-Cores=logging/aux.
CPU_AFFINITY_INGESTION:  list = [0, 1]       # P-Core 0 HT pair — network ingestion
CPU_AFFINITY_ANALYTICS:  list = [2, 3, 4, 5] # P-Cores 1 & 2 HT pairs — analytics
CPU_AFFINITY_EXECUTION:  list = [6, 7]       # P-Core 3 HT pair — order routing
CPU_AFFINITY_LOGGING:    list = [16, 17, 18, 19]  # E-Cores — async log/metrics

# ── Instruments ────────────────────────────────────────────────────────────────
INSTRUMENTS = {
    "NIFTY": {
        "security_id":       "13",
        "feed_segment":      0,
        "exchange":          "NSE_FNO",
        "lot_size":          65,
        "tick_size":         0.05,
        "strike_interval":   50,
        "option_expiry_day": 1,
    },
    "BANKNIFTY": {
        "security_id":       "25",
        "feed_segment":      0,
        "exchange":          "NSE_FNO",
        "lot_size":          30,
        "tick_size":         0.05,
        "strike_interval":   100,
        "option_expiry_day": 3,
    },
}

# ── Option Chain Matrix Sizing ─────────────────────────────────────────────────
# Pre-allocated numpy array dimension for vectorized chain processing.
# 31 strikes covers ATM±15 at NIFTY 50-pt intervals = 1500 pts either side.
STRIKES_COUNT_PER_CHAIN: int = 31

VIX_SECURITY_ID:  str = "999901"
VIX_FEED_SEGMENT: int = 0

# ── Capital & risk ─────────────────────────────────────────────────────────────
TOTAL_CAPITAL: float           = 100_000.0
RISK_PCT_PER_TRADE: float      = 0.025   # 2.5% = ₹2,500 per trade
RISK_PCT_TRADE_2: float        = 0.025   # second position same budget
DAILY_DRAWDOWN_KILL_PCT: float = 0.025   # kill switch at ₹2,500 daily loss
MAX_LOTS_OVERRIDE: int         = 4       # hard ceiling regardless of regime
MAX_HOLD_DURATION_MINUTES: int = 15      # legacy; superseded by REGIME_AWARE_MAX_HOLD_BARS

# ── Regime & VIX ──────────────────────────────────────────────────────────────
REGIME_VIX_LOW_MAX: float      = 13.0
REGIME_VIX_TRENDING_MAX: float = 20.0
REGIME_LOCK_BARS: int          = 3
VIX_DISABLE_CONCURRENT_ABOVE: float = 18.0

VIX_LOT_CAPS = {
    "LOW":      {"max_vix": 13,  "max_lots": 4},   # calm: up to 4 lots
    "TRENDING": {"max_vix": 20,  "max_lots": 3},   # normal: up to 3 lots
    "SPIKE":    {"max_vix": 999, "max_lots": 2},   # v12: raised 1→2. High VIX = wider
                                                    # premiums so 2.5% budget on inflated
                                                    # options still respects risk cap.
}

# ── Strategy windows ───────────────────────────────────────────────────────────
STRATEGY_WINDOWS = {
    "ORB":            {"start": "09:15", "end": "10:30"},
    "VWAP":           {"start": "09:15", "end": "14:45"},
    "VWAP_PURSUIT":   {"start": "09:15", "end": "14:45"},
    "EMA":            {"start": "09:15", "end": "14:45"},
    "SQUEEZE":        {"start": "09:25", "end": "15:00"},
    "MICROSTRUCTURE": {"start": "09:25", "end": "15:00"},
    "SMC":            {"start": "09:16", "end": "15:00"},
    "MEAN_REV":       {"start": "09:25", "end": "14:45"},
    "GAMMA_SQUEEZE":  {"start": "13:30", "end": "15:10"},
}
ALL_DAY_TRADING: bool = True
RESERVE_PCT: float    = 0.20

# ── SL parameters ─────────────────────────────────────────────────────────────
# SL_ATR_BY_REGIME: multiplier applied to ATR to get the initial hard SL distance.
# Used by risk_engine via get_sl_atr_mult(). Wider in TRENDING (trend needs room).
SL_ATR_BY_REGIME: dict = {
    "LOW":      1.2,
    "TRENDING": 1.5,
    "SPIKE":    1.0,
}
ATR_SL_MULTIPLIER: float  = 1.4   # regime-unaware fallback only
MAX_SL_PREMIUM_PCT: float = 0.10  # v13: tightened from 0.12 → 0.10
ATR_PERIOD: int           = 14
ATR_TIMEFRAME_MINUTES: int = 1

# SL as % of entry premium — caps the ATR-derived SL on cheap options
# v13: TRENDING/SPIKE tightened from 0.10 → 0.075 (postmortem: both losses hit the
# 10% cap exactly; 7.5% cuts max per-trade loss by 25% with negligible false-exit risk)
SL_PREMIUM_PCT = {
    "LOW":      0.06,
    "TRENDING": 0.075,
    "SPIKE":    0.075,
}
SL_PREMIUM_PCT_EXPIRY_PM = {
    "LOW":      0.20,
    "TRENDING": 0.25,
    "SPIKE":    0.30,
}
SL_LIMIT_PCT: float = 0.97   # STOP_LOSS limit = trigger × 0.97

# ── AUTHORITATIVE TSL: Hard-Floor Milestone Ladder ────────────────────────────
# One system. Supersedes all previous TSL implementations.
#
# How it works:
#   Phase 0 (profit < TSL_MILESTONE1_PCT):
#     Hard SL only. No broker TSL order. Operator sees debug log if profit > 3%.
#
#   Phase 2+ (profit >= TSL_MILESTONE1_PCT = 5%):
#     SL snaps to entry × (1 + TSL_BREAKEVEN_LOCK).
#     Broker order: modify_order on existing SL (atomic, no gap window).
#     For every TSL_LADDER_STEP_PROFIT (2%) above milestone,
#     SL floor rises by TSL_LADDER_STEP_SL × entry (1.5% of entry per rung).
#     SL floor never retreats.
#
#   Expiry day: ladder_step_sl uses TSL_ZONE3_TRAIL_EXPIRY instead of
#     TSL_LADDER_STEP_SL — tighter locking for gamma-amplified moves.
#
# Forensic basis:
#   13-May trade: entry ₹209.70, peak ₹227.05 (+8.27%).
#   At 10% threshold: TSL never armed. Trade reversed, manual exit at ₹227.
#   At 5% threshold: SL would snap to ₹210.75 at ₹220.19.
#   At +8.27%: floor = ₹213.90 (1 ladder step above milestone).
#   Guaranteed P&L = ₹+273 minimum vs ₹0 risk with old system.
# ── Binary Snap profit protection (v12) ───────────────────────────────────────
# Replaces multi-step milestone ladder with a single atomic snap.
# Eliminates the 10+ broker modify_order calls per trade that caused 400-errors.
#
# How it works (exactly 2 broker calls per profitable trade):
#   Step 1: When profit >= SNAP_TRIGGER_PCT (5%):
#     → Aggressive LIMIT sell of SNAP_EXIT_FRACTION (60%) of position
#       at current_ltp × SNAP_LIMIT_PCT (98%) — fills immediately, avoids slippage
#     → modify_order on existing SL to entry × (1 + SNAP_BREAKEVEN_LOCK)
#   Step 2: Remaining 40% protected at breakeven. Held until hard time exit.
#
# Broker call count: 2 total (1 LIMIT sell + 1 modify_order SL)
# vs previous ladder: 8-12 modify_order calls per trade
#
# Invariant preserved: "once 5% profit seen, we CANNOT lose money"
#   60% exits at ≥5% profit → guaranteed P&L on that fraction
#   40% SL at entry+0.5% → worst case = tiny gain on remainder
SNAP_TRIGGER_PCT: float     = 0.060    # snap fires at 6% profit
SNAP_EXIT_FRACTION: float   = 0.60    # exit 60% of position at snap
SNAP_LIMIT_PCT: float       = 0.98    # aggressive limit = ltp × 98% (fills immediately)
SNAP_BREAKEVEN_LOCK: float  = 0.005   # remaining SL snaps to entry × 1.005
TSL_MODIFY_RETRY_BAND: float = 0.001  # MARKET fallback if within 0.1% of floor
TSL_TICK_ADVANCE: bool       = True
TSL_ZONE3_TRAIL_EXPIRY: float = 0.08  # unused in binary snap — kept for import compat

# Legacy ladder constants (import compat only — not used in v12 logic)
# ── Expiry-PM snap overrides (after 13:30 on expiry day) ─────────────────────
# Theta decay accelerates sharply after 13:30 on expiry. Tighter snap trigger
# locks profits faster; larger exit fraction reduces remaining theta exposure.
SNAP_TRIGGER_PCT_EXPIRY_PM: float    = 0.035   # fire at 3.5% (vs 6% normal)
SNAP_EXIT_FRACTION_EXPIRY_PM: float  = 0.75    # exit 75% (vs 60% normal)
SNAP_BREAKEVEN_LOCK_EXPIRY_PM: float = 0.002   # tighter BE lock on remainder

TSL_MILESTONE1_PCT: float     = SNAP_TRIGGER_PCT
TSL_BREAKEVEN_LOCK: float     = SNAP_BREAKEVEN_LOCK
TSL_LADDER_STEP_PROFIT: float = 0.02
TSL_LADDER_STEP_SL: float     = 0.015
TSL_USE_LIMIT_FROM_ZONE2: bool = True

# ── Expiry day overrides ───────────────────────────────────────────────────────
EXPIRY_PM_NO_NEW_ENTRIES: str    = "14:45"
EXPIRY_PM_DELTA_MAX: float       = 0.35
EXPIRY_PM_DELTA_MIN: float       = 0.18
EXPIRY_PM_MAX_LOTS: int          = 2
T1_RR_EXPIRY: float              = 1.0    # book T1 faster on expiry (theta decay)
MAX_HOLD_BARS_EXPIRY: int        = 12     # cap hold to 12 bars after 12:00 on expiry
MEAN_REV_EXPIRY_LAST_ENTRY: str  = "13:30"  # no MEAN_REV entries after this on expiry
ORB_WINDOW_MINUTES_EXPIRY: int   = 15     # tighter ORB range on expiry day
TSL_RESUBSCRIBE_DRIFT_STRIKES: int = 5    # log CRITICAL if ATM drifts >5 strikes

# ── T1/T2 targets ─────────────────────────────────────────────────────────────
T1_RR_BY_REGIME_STRATEGY: dict = {
    "SPIKE":    {"default": 1.25},
    "LOW":      {"default": 1.15},
    "TRENDING": {
        "default":        1.20,
        "ORB":            1.20,
        "VWAP":           1.20,
        "VWAP_PURSUIT":   1.20,
        "EMA":            1.20,
        "SQUEEZE":        1.20,
        "MEAN_REV":       1.20,
        "MICROSTRUCTURE": 1.25,
    },
}
T2_RR_BY_REGIME_STRATEGY: dict = {
    "SPIKE":    {"default": 1.4},
    "LOW":      {"default": 1.3},
    "TRENDING": {"default": 1.35},
}
T2_LEG_ENABLED: bool   = True
T2_LEG_FRACTION: float = 0.25

# ── Regime-aware max hold bars ─────────────────────────────────────────────────
# Authoritative hold limits. Legacy MAX_HOLD_BARS dict retained as fallback only.
# Note: exit hierarchy in risk_engine skips max_hold when T1 is hit or TSL is armed.
REGIME_AWARE_MAX_HOLD_BARS: dict = {
    "ORB":            {"TRENDING": 25, "LOW": 20, "SPIKE": 12},
    "VWAP":           {"TRENDING": 30, "LOW": 20, "SPIKE": 12},
    "VWAP_PURSUIT":   {"TRENDING": 30, "LOW": 20, "SPIKE": 12},
    "EMA":            {"TRENDING": 30, "LOW": 20, "SPIKE": 12},
    "SQUEEZE":        {"TRENDING": 25, "LOW": 20, "SPIKE": 10},
    "MEAN_REV":       {"TRENDING": 20, "LOW": 25, "SPIKE": 10},
    "SMC":            {"TRENDING": 25, "LOW": 20, "SPIKE": 12},
    "MICROSTRUCTURE": {"TRENDING":  3, "LOW":  3, "SPIKE":  2},
    "GAMMA_SQUEEZE":  {"TRENDING": 10, "LOW": 10, "SPIKE":  8},
}
MAX_HOLD_BARS: dict = {   # fallback for strategies not in REGIME_AWARE table
    "ORB": 20, "VWAP": 15, "EMA": 20,
    "SQUEEZE": 20, "SMC": 18, "MICROSTRUCTURE": 3, "GAMMA_SQUEEZE": 10,
}

# ── Signal confidence thresholds ───────────────────────────────────────────────
# Confidence gates the trade (pass/fail). Lot size is capital-driven, not
# confidence-driven. These are the minimum scores a signal must reach.
MIN_CONFIDENCE_TRENDING: float = 0.45
MIN_CONFIDENCE_SPIKE: float    = 0.55
MIN_CONF_BY_STRATEGY = {
    "ORB":            0.45,
    "VWAP":           0.50,
    "VWAP_PURSUIT":   0.55,
    "MEAN_REV":       0.50,
    "SQUEEZE":        0.40,
    "EMA":            0.40,
    "MICROSTRUCTURE": 0.45,
    "GAMMA_SQUEEZE":  0.40,
}

# ── Entry guards ───────────────────────────────────────────────────────────────
ATM_GUARD_PCT: float          = 0.85    # entry >= 85% of ATM ltp (OTM filter)
ATM_GUARD_ENABLED: bool       = True
INSTRUMENT_LOCK_WHILE_OPEN: bool = True  # block same instrument+direction re-entry

# ── Trend strength gate ────────────────────────────────────────────────────────
# TREND_STRENGTH_MIN_BOS = 1: require 1 confirmed BOS in the trade direction
# after confirmed_trend flips (the 2-BOS CHoCH confirmation in smc.py already
# ensures confirmed_trend only flips after 2 structural BOS, so total structure
# confirmation = 2 CHoCH BOS + 1 trend-strength BOS = 3 structural events).
# Setting this to 2 would require 4 total structural events — too restrictive.
TREND_STRENGTH_MIN_BOS: int  = 0   # value is 0; capture early structural flips
TREND_STRENGTH_ENABLED: bool = True
MEAN_REV_CHOCH_COOLING_BARS: int = 15  # extra cooling bars for MEAN_REV after CHoCH

# ── VWAP pursuit thresholds (feature flag lives in strategy_vwap_pursuit.py) ──
# These are thresholds only. The decision logic of when to switch between
# crossover mode and pursuit mode lives in strategy_vwap_pursuit.py, not here.
VWAP_TREND_PURSUIT_ENABLED: bool = True   # master on/off for strategy registration
VWAP_PURSUIT_BAND_PCT: float     = 0.0030  # price within 0.30% of VWAP = pullback zone
VWAP_PURSUIT_MIN_BOS: int        = 2       # minimum 15m BOS before pursuit mode arms

# ── Momentum confirmation ──────────────────────────────────────────────────────
MOMENTUM_CONFIRM_BARS: int       = 3
MOMENTUM_CONFIRM_ATR_MULT: float = 0.5

# ── Signal funnel — weighted scoring model (v12) ──────────────────────────────
# Replaces binary pass/fail gates with an additive score (max 9 points).
# A signal fires when total score >= ENTRY_SCORE_THRESHOLD.
#
# Score breakdown:
#   VWAP position     0-3 pts  (primary — institutional fair value)
#   5-bar momentum    0-2 pts  (micro-momentum at inception, not exhaustion)
#   Cumulative delta  0-2 pts  (order flow: who is aggressively hitting price)
#   SMC trend         0-1 pt   (context bonus — no longer a hard block)
#   OBI               0-1 pt   (order book imbalance confirmation)
#
# Key design change: SMC trend is additive, not blocking.
# A strong VWAP+Delta+Momentum alignment (5+ pts) can fire without SMC alignment.
# This directly addresses PE blindness on gap-up days and CHoCH-whipsaw sessions.
ENTRY_SCORE_THRESHOLD: int = 6      # v13: raised from 5→6 (funnel v15)
VWAP_SCORE_STRONG: float  = 0.005   # >0.5% from VWAP = 3 pts
VWAP_SCORE_MILD: float    = 0.0     # at VWAP = 2 pts (any side)
DELTA_SCORE_STRONG: int    = 1000   # CE side: cum_delta > +1000 = 2 pts
DELTA_SCORE_STRONG_PE: int = 400    # v13: PE side: cum_delta < -400 = 2 pts (asymmetric)
DELTA_SCORE_MILD: int      = 0      # any directional delta = 1 pt (both sides)
MOMENTUM_BARS: int            = 5      # bars window for micro-momentum check
FUNNEL_MAX_SCORE: int         = 10     # max achievable score with PCR factor (v15)
PCR_DIVERGENCE_THRESHOLD: float = 0.02 # abs(pcr_velocity) threshold for PCR factor
MIDDAY_SESSION_SCORE_EXTRA: int = 1    # extra point required in MIDDAY/AFTERNOON windows
# Legacy neutral-gate constants (kept for import compat, unused in v12)
FUNNEL_NEUTRAL_PE_MIN_CONDITIONS: int = 2
FUNNEL_NEUTRAL_CE_MIN_CONDITIONS: int = 2

# ── OTM entry guard ────────────────────────────────────────────────────────────
VWAP_DEVIATION_PCT: float         = 0.0125
VWAP_GAP_DAY_DEVIATION_PCT: float = 0.005  # gap-day PE: trigger if >0.5% below VWAP

# ── Strategy-specific parameters ──────────────────────────────────────────────
ORB_WINDOW_MINUTES: int        = 15
ORB_BREAKOUT_BUFFER_PCT: float = 0.0002
ORB_VOLUME_MULT: float         = 0.8

VWAP_VOLUME_SPIKE_MULT: float = 5.0
VWAP_RSI_OVERBOUGHT: int      = 75
VWAP_RSI_OVERSOLD: int        = 25
VWAP_RSI_PERIOD: int          = 7

SQUEEZE_OI_DROP_PCT: float    = 0.05
SQUEEZE_PRICE_RISE_PCT: float = 0.003
SQUEEZE_BREADTH_MIN: float    = 0.60

EMA_FAST: int            = 5
EMA_SLOW: int            = 21
EMA_VOLUME_MULT: float   = 1.1
EMA_OI_CHANGE_PCT: float = 0.015

MEAN_REV_BB_PERIOD: int     = 20
MEAN_REV_BB_STD: float      = 2.0
MEAN_REV_MAX_HOLD_BARS: int = 25

CDD_WINDOW_SECONDS: int             = 60
CDD_TIME_STOP_SECONDS: int          = 180
CDD_SPREAD_THRESHOLD_TICKS: int     = 2
CDD_OI_STRIKE_CONCENTRATION: float  = 0.15

THETA_TIME_VALUE_MIN_RATIO: float   = 0.10

# ── Server-Side Native OCO Fractional Constants ───────────────────────────────
# These are fractional multipliers applied to entry_premium at fill time.
# Used by execution_engine when constructing the broker OCO bracket payload.
# bo_stop_loss_value = entry_premium × (1 - OCO_SL_OFFSET_PCT)
# bo_profit_value    = entry_premium × (OCO_TARGET_OFFSET_PCT - 1)
OCO_ENTRY_SLIPPAGE_BUFFER: float = 1.005   # widen limit by 0.5% for fast fills
OCO_SL_TRIGGER_PCT: float        = 0.925   # 7.5% hard stop trigger (1 - 0.075)
OCO_SL_LIMIT_PCT: float          = 0.900   # execution floor 2.5% below trigger
OCO_TARGET_PCT: float            = 1.150   # 15% profit target

# ── OTM Guard Chain Staleness Bypass ─────────────────────────────────────────
# When ctx.timestamp is older than CHAIN_STALENESS_SECONDS, the OTM guard in
# risk_engine is bypassed. A stale chain cannot reliably anchor the ATM reference;
# the signal's own entry_premium (from live option ticks) is more accurate.
# Context: 25-May 10:29 MEAN_REV BNIFTY CE score=7 was blocked because the OTM
# guard compared against an ATM that was 18 seconds stale.
CHAIN_STALENESS_SECONDS: int         = 90   # bypass OTM guard when chain > 90s old

# ── Alpha Pipeline Signal Funnel Scoring ──────────────────────────────────────
# Thresholds for incorporating alpha_pipeline scalars into signal_funnel.
ALPHA_PEC_SCORE_THRESHOLD: float     = 1.3    # PEC >= 1.3 → option leading spot
ALPHA_PREMIUM_VWAP_PTS: int          = 1      # +1 pt when premium above VWAP
ALPHA_DEPTH_PRESSURE_CE_MIN: float   = 1.30   # CE: L2 pressure >= 1.30 → +1
ALPHA_DEPTH_PRESSURE_PE_MAX: float   = 0.77   # PE: L2 pressure <= 0.77 → +1
ALPHA_OI_VEL_UNWIND_THRESHOLD: float = -300.0 # contracts/s — strong unwinding
ALPHA_OI_VEL_ACCUMULATE_MIN: float   =  200.0 # contracts/s — strong accumulation
ALPHA_MAX_PTS: int                   = 2      # cap: at most 2 alpha pts per signal

# ── Alpha Pipeline Microstructural Constants ──────────────────────────────────
# Used by signals/alpha_pipeline.py for tick-granular indicator computation.

# Minimum spot index move (%) before PEC is computed.
# Avoids division-by-near-zero noise on flat ticks.
PEC_MIN_SPOT_MOVE_PCT: float = 0.0005     # 0.05% minimum move

# Rolling window size (seconds) for tick-level OI velocity.
# Spec: OI_velocity = (OI_t - OI_{t-10s}) / 10
OI_VELOCITY_WINDOW_SECONDS: int = 10

# Minimum tick count before a per-contract Premium VWAP is considered reliable.
# Prevents a single stale tick from defining the VWAP on illiquid strikes.
PREMIUM_VWAP_MIN_TICKS: int = 5

# OI change per 10-second window that signals significant unwinding activity.
# Negative = put writers covering / call writers distributing.
OI_UNWIND_THRESHOLD: int = -5000          # contracts / 10 seconds

# PEC threshold above which an option is considered to be LEADING the spot move.
# PEC > PEC_MOMENTUM_THRESHOLD → gamma squeeze / institutional accumulation signal.
# PEC < 1/PEC_MOMENTUM_THRESHOLD → option lagging → premium compression → fade.
PEC_MOMENTUM_THRESHOLD: float = 1.5

# Minimum bid/ask depth levels to sum for 5-level pressure gradient.
# If fewer levels are populated, computation uses whatever is available.
DEPTH_LEVELS: int = 5

# ── Execution ──────────────────────────────────────────────────────────────────
IOC_TIMEOUT_SECONDS: int  = 2
PRICE_VALIDITY_PCT: float = 0.008
CHASE_ABORT_PCT: float    = 0.015
LIMIT_OFFSET_PCT: float   = 0.007

# ── Delta exposure ─────────────────────────────────────────────────────────────
ALLOW_HEDGE_OPPOSITE_DIRECTION: bool = True
MAX_SAME_DIRECTION_POSITIONS: int    = 5
NET_DELTA_CAP: float                 = 1.7

# ── Reconciliation ─────────────────────────────────────────────────────────────
RECONCILE_INTERVAL_SECONDS: int       = 60
RECONCILE_INTERVAL_FINAL_SECONDS: int = 30
RECONCILE_FINAL_WINDOW_START: str     = "15:00"

# ── Session-aware slippage ─────────────────────────────────────────────────────
SLIPPAGE_PCT_BY_WINDOW = {
    "PRE": 0.008, "ORB": 0.005, "PEAK": 0.003,
    "MIDDAY": 0.0015, "AFTERNOON": 0.002,
    "SQUAREOFF": 0.004, "DEFAULT": 0.003,
}
SLIPPAGE_EXPIRY_MULTIPLIER: float = 1.5

# ── IV / OI thresholds ────────────────────────────────────────────────────────
IV_SKEW_SPIKE_THRESHOLD: float = 1.15
IV_SKEW_TIGHTEN_PCT: float     = 10.0
IV_CEIL_ORB: float      = 90.0
IV_CEIL_VWAP: float     = 95.0
IV_CEIL_EMA: float      = 90.0
IV_CEIL_MEAN_REV: float = 55.0
IV_CEIL_SQUEEZE: float  = 90.0
OI_MIN_ORB: float       = 0.02
OI_MIN_EMA: float       = 0.04
OI_MAX_MEAN_REV: float  = 0.04

# ── Session clock ──────────────────────────────────────────────────────────────
SESSION = {
    "freeze_end":       "09:20",
    "orb_end":          "09:45",
    "peak_end":         "11:30",
    "midday_end":       "13:30",
    "afternoon_end":    "14:45",
    "squareoff_window": "14:59",
    "no_new_entries":   "15:00",
    "hard_exit":        "15:20",
}

HARD_EXIT_TIME: str = "15:20"

# ── Miscellaneous ──────────────────────────────────────────────────────────────
MIN_OBI_CE: float = 1.15   # import-compat stub (not used in risk logic)
MAX_OBI_PE: float = 0.85


# ── Helper functions ───────────────────────────────────────────────────────────

def get_sl_atr_mult(regime: str) -> float:
    return SL_ATR_BY_REGIME.get(regime, ATR_SL_MULTIPLIER)


def get_t1_rr(regime: str, strategy_id: str) -> float:
    regime_map = T1_RR_BY_REGIME_STRATEGY.get(regime, {"default": 1.3})
    return regime_map.get(strategy_id, regime_map.get("default", 1.3))


def get_t2_rr(regime: str) -> float:
    return T2_RR_BY_REGIME_STRATEGY.get(regime, {"default": 2.0}).get("default", 2.0)


def get_max_hold_bars(strategy: str, regime: str) -> int:
    strat_map = REGIME_AWARE_MAX_HOLD_BARS.get(strategy)
    if strat_map:
        return strat_map.get(regime, strat_map.get("TRENDING", MAX_HOLD_BARS.get(strategy, 20)))
    return MAX_HOLD_BARS.get(strategy, 20)


def is_expiry_day(symbol: str, current_date: date) -> bool:
    from core.instrument_master import EXPIRY_DATES
    actual_expiry = EXPIRY_DATES.get(symbol)
    if actual_expiry:
        return str(current_date) == actual_expiry
    return INSTRUMENTS.get(symbol, {}).get("option_expiry_day", -1) == current_date.weekday()


def is_expiry_afternoon(symbol: str, t: time, current_date: date) -> bool:
    return is_expiry_day(symbol, current_date) and t >= time(13, 0)


def expiry_no_new_entries(symbol: str, t: time, current_date: date) -> bool:
    h, m = EXPIRY_PM_NO_NEW_ENTRIES.split(":")
    return is_expiry_day(symbol, current_date) and t >= time(int(h), int(m))


# ═══════════════════════════════════════════════════════════════════════════════
# DEPRECATED — kept only for import compatibility with legacy strategy files.
# Nothing in risk_engine.py, execution_engine.py, or any strategy file that
# was updated after v9 should import from this section.
# These will be removed in v12 once all strategy files are confirmed clean.
# ═══════════════════════════════════════════════════════════════════════════════

# Step-lock system (superseded by milestone ladder)
TSL_STEP_PCT_BY_REGIME: dict     = {"TRENDING": 0.08, "LOW": 0.06, "SPIKE": 0.04}
TSL_DEFAULT_STEP_PCT: float      = 0.07
TRAILING_TSL_ACCEL_THRESHOLD: float  = 0.20
TRAILING_TSL_ACCEL_MULTIPLIER: float = 0.60

# Three-zone system (superseded by milestone ladder)
TSL_ZONE2_PCT: float   = TSL_MILESTONE1_PCT   # alias pointing at live value
TSL_ZONE3_PCT: float   = 0.15
TSL_ZONE2_LOCK: float  = TSL_BREAKEVEN_LOCK   # alias pointing at live value
TSL_ZONE3_TRAIL: float = 0.12

# Removed from on_bar_close — milestone ladder supersedes squareoff ATR
TSL_SQUAREOFF_ATR_MULT: float = 0.2   # DO NOT USE — kept for import compat only


def get_tsl_step_pct(regime: str) -> float:
    """DEPRECATED — step-lock system removed. Returns TSL_DEFAULT_STEP_PCT."""
    return TSL_STEP_PCT_BY_REGIME.get(regime, TSL_DEFAULT_STEP_PCT)
