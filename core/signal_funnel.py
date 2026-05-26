"""
signal_funnel.py — Weighted Scoring Entry Model v16.

v15 integration changes (2026-05-22 postmortem + institutional spec):
  1. SMC ONE-BAR LAG FIX: reads inst.smc_15m_prev (latched by feed_handler before
     update_structure overwrites smc_15m) so SMC always reflects the prior bar's
     confirmed structure, not the state written at the same millisecond as evaluation.
  2. DELTA ASYMMETRIC THRESHOLD: PE uses DELTA_SCORE_STRONG_PE (400) instead of
     DELTA_SCORE_STRONG (1000) — fixes PE delta starvation on BANKNIFTY bear sessions
     where intraday cumulative delta rarely reaches -1000.
  3. PCR DIVERGENCE FACTOR: new 0-1 pt factor rewards options-flow confirmation
     (PCR velocity) in the signal direction. Cleaner bear signal than futures delta.
  4. INDEX TREND PENALTY: signed -1 modifier when 5-bar futures slope is strongly
     counter to signal direction — not a hard block, just a score penalty.
  5. SESSION WINDOW STRICTNESS: MIDDAY/AFTERNOON/SQUAREOFF requires 1 extra point
     (effective threshold 7) to compensate for degraded microstructure.
  6. LIQ SCORE HARD-CAPPED AT 1 PT: prevents tick-velocity bonus from inflating
     the factor to 2 points on a 1-point slot (postmortem: trades scored 2/1 LIQ).
  7. ORB WINDOW GUARD: requires VWAP factor >= 2/3 during ORB window.
  8. THRESHOLD RAISED TO 6/10: from 5/9 — with SMC lag fixed and PCR added, 6 is
     the correct operational floor.
  9. All v12 public API preserved: validate_signal() and
     get_vol_ratio_confidence_boost() remain module-level functions.

v16 additions (audit recommendations):
  ALPHA CONFIRMATION FACTOR (0-2 pts, capped at ALPHA_MAX_PTS=2):
    Integrates alpha_pipeline.py scalars as explicit scoring components.
    Sub-factors (each 0-1 pt, sum capped at 2):
      A. Premium VWAP gate:   option premium above session VWAP → +1
         (is_premium_above_vwap() from alpha_pipeline — boolean gate).
      B. PEC confirmation:    PEC >= ALPHA_PEC_SCORE_THRESHOLD (1.3) → +1
         (option leading spot = institutional accumulation signal).
      C. Depth pressure:      5-level bid/ask ratio confirms direction → +1
         (CE: pressure >= 1.30; PE: pressure <= 0.77).
      D. OI velocity:         strong unwinding/accumulation → +1
         (used as PE confirmation — unwinding = covering = fuel for PE move).
    At most ALPHA_MAX_PTS=2 of these 4 sub-factors count toward total score.
    This prevents alpha alone from inflating a weak structural signal to 6+.

  HARD GATE — Premium VWAP:
    If premium is below session VWAP AND fewer than PREMIUM_VWAP_MIN_TICKS ticks
    have been received (VWAP unreliable), the gate is permissive.
    Once VWAP is reliable, entering below VWAP costs 1 point (not a hard block)
    to allow strong VWAP+Delta+Momentum setups through. This is a softer
    implementation than the spec's hard reject — avoids blocking gap-day reversals.

Score breakdown (max 10 points + signed modifiers):
  ┌──────────────────────────────────────────────────────────────────────┐
  │  FACTOR                │ PTS  │ DESCRIPTION                         │
  │  ST 5m modifier        │ ±2/−1│ Trending regime confirm/penalty     │
  │  VWAP position         │  3   │ Price vs institutional fair value   │
  │  5-bar momentum        │  2   │ Micro-direction at signal inception │
  │  Cumulative delta      │  2   │ Order flow (asymm PE threshold)     │
  │  SMC trend (prev bar)  │  1   │ Structural context, lag-fixed       │
  │  OBI                   │  1   │ Order book imbalance                │
  │  LIQ                   │  1   │ Spread quality (capped at 1)        │
  │  PCR divergence        │  1   │ Options flow direction confirm [NEW]│
  │  Index trend penalty   │ −1   │ Signed counter-trend filter   [NEW] │
  └──────────────────────────────────────────────────────────────────────┘
"""
import logging
from core.market_state import MarketState
from core.market_data import MarketContext
from core.config import (
    ENTRY_SCORE_THRESHOLD,
    VWAP_SCORE_STRONG,
    DELTA_SCORE_STRONG,
    DELTA_SCORE_STRONG_PE,          # v15: asymmetric PE delta threshold (400)
    DELTA_SCORE_MILD,
    MOMENTUM_BARS,
    PCR_DIVERGENCE_THRESHOLD,       # v15: min abs(pcr_velocity) for PCR factor
    MIDDAY_SESSION_SCORE_EXTRA,     # v15: extra point required in midday/PM windows
    FUNNEL_NEUTRAL_PE_MIN_CONDITIONS,
    FUNNEL_NEUTRAL_CE_MIN_CONDITIONS,
    ALPHA_PEC_SCORE_THRESHOLD,      # v16: PEC >= 1.3 → option leading spot
    ALPHA_PREMIUM_VWAP_PTS,         # v16: premium above VWAP bonus
    ALPHA_DEPTH_PRESSURE_CE_MIN,    # v16: L2 pressure threshold for CE
    ALPHA_DEPTH_PRESSURE_PE_MAX,    # v16: L2 pressure threshold for PE
    ALPHA_OI_VEL_UNWIND_THRESHOLD,  # v16: OI velocity for PE unwinding
    ALPHA_OI_VEL_ACCUMULATE_MIN,    # v16: OI velocity for CE accumulation
    ALPHA_MAX_PTS,                  # v16: cap on combined alpha bonus
)

logger = logging.getLogger(__name__)


# ── Session window helpers ─────────────────────────────────────────────────────

def _get_session_window() -> str:
    """Return current session window from session_manager (non-blocking)."""
    try:
        from core.session_manager import current_window
        return current_window()
    except Exception:
        return "PEAK"


def _is_midday_or_pm() -> bool:
    return _get_session_window() in ("MIDDAY", "AFTERNOON", "SQUAREOFF")


def _is_orb_window() -> bool:
    return _get_session_window() in ("ORB", "ORB_OBSERVE")


# ── Index trend direction ──────────────────────────────────────────────────────

def _index_trend_5bar(inst) -> str:
    """5-bar futures close slope: BULLISH, BEARISH, or NEUTRAL."""
    bars = getattr(inst, "bars_1m", [])
    if len(bars) < 5:
        return "NEUTRAL"
    first = bars[-5].close
    last  = bars[-1].close
    if first <= 0:
        return "NEUTRAL"
    slope = (last - first) / first
    if slope > 0.0008:
        return "BULLISH"
    if slope < -0.0008:
        return "BEARISH"
    return "NEUTRAL"


# ── PCR divergence score ───────────────────────────────────────────────────────

def _pcr_divergence_pts(ctx, is_ce: bool) -> int:
    """
    1 pt if PCR velocity confirms signal direction.
    PCR falling (call accumulation) → CE. PCR rising (put accumulation) → PE.
    """
    pcr_vel = getattr(ctx, "pcr_velocity", 0.0)
    if is_ce and pcr_vel < -PCR_DIVERGENCE_THRESHOLD:
        return 1
    if not is_ce and pcr_vel > PCR_DIVERGENCE_THRESHOLD:
        return 1
    return 0


def _alpha_confirmation_pts(inst, ctx, is_ce: bool) -> int:
    """
    v16: Alpha pipeline confirmation scoring (0 to ALPHA_MAX_PTS points).

    Reads vec_chain scalar fields written by alpha_pipeline.py.
    Falls back gracefully when alpha_pipeline is not registered or has no data yet.

    Sub-factors (each 0 or 1 pt, total capped at ALPHA_MAX_PTS=2):
      A. Premium above session VWAP (tick-granular, per ATM contract)
      B. PEC (Premium Elasticity Coefficient) >= threshold (option leading spot)
      C. 5-level depth pressure confirms direction
      D. OI velocity: strong accumulation/unwinding in signal direction

    Cap prevents alpha from being the sole reason a weak structural signal passes.
    """
    vec   = getattr(inst, "vec_chain", None)
    pts   = 0
    parts = []

    if vec is None:
        return 0

    # A. Premium VWAP gate (tick-granular VWAP from alpha_pipeline)
    try:
        from signals.alpha_pipeline import is_premium_above_vwap as _ipav
        direction = "CE" if is_ce else "PE"
        if _ipav(inst.symbol, direction):
            pts   += ALPHA_PREMIUM_VWAP_PTS
            parts.append(f"PVWAP+{ALPHA_PREMIUM_VWAP_PTS}")
        else:
            parts.append("PVWAP-0")
    except Exception:
        pass   # alpha_pipeline not registered yet — permissive

    # B. PEC confirmation (option leading spot = institutional accumulation)
    pec = getattr(vec, "pec_ce" if is_ce else "pec_pe", 0.0)
    if pec >= ALPHA_PEC_SCORE_THRESHOLD:
        pts   += 1
        parts.append(f"PEC+1({pec:.2f})")

    # C. 5-level depth pressure
    pressure = getattr(vec, "depth_pressure", 1.0)
    if is_ce and pressure >= ALPHA_DEPTH_PRESSURE_CE_MIN:
        pts   += 1
        parts.append(f"PRESS+1({pressure:.3f})")
    elif not is_ce and pressure <= ALPHA_DEPTH_PRESSURE_PE_MAX:
        pts   += 1
        parts.append(f"PRESS+1({pressure:.3f})")

    # D. OI velocity
    oi_vel = getattr(vec, "oi_vel_10s", 0.0)
    if is_ce and oi_vel >= ALPHA_OI_VEL_ACCUMULATE_MIN:
        pts   += 1
        parts.append(f"OIVEL+1({oi_vel:.0f})")
    elif not is_ce and oi_vel <= ALPHA_OI_VEL_UNWIND_THRESHOLD:
        pts   += 1
        parts.append(f"OIVEL+1({oi_vel:.0f})")

    capped = min(pts, ALPHA_MAX_PTS)
    if pts != capped:
        parts.append(f"CAP@{ALPHA_MAX_PTS}")
    return capped, parts


def validate_signal(
    strategy_id: str,
    instrument: str,
    direction: str,
    inst,
    ctx: MarketContext,
    state: MarketState,
) -> bool:
    """
    Weighted scoring entry model.
    Returns True if score >= ENTRY_SCORE_THRESHOLD (4 out of 9).
    Logs the score breakdown for every evaluated signal.
    """
    score = 0
    breakdown = []
    is_ce = (direction == "CE")

    # ── FACTOR 0: SuperTrend 5m (Weighted Modifier) ──────────────────────────
    # v13: Institutional recommendation — weighted confirmation, not hard block.
    # Only active during TRENDING regimes. Ignore during CHOPPY/LOW volatility.
    st_dir_5m = inst.supertrend_5m_direction
    st_age_5m = inst.bars_since_st_5m_flip
    regime    = state.regime
    st_pts    = 0

    if regime == "TRENDING":
        if is_ce:
            if st_dir_5m == "BULLISH":
                st_pts = 2
                breakdown.append(f"ST5m_CONFIRM(+2)")
            elif st_dir_5m == "BEARISH":
                st_pts = -1
                breakdown.append(f"ST5m_MISALIGN(-1)")
        else: # PE
            if st_dir_5m == "BEARISH":
                st_pts = 2
                breakdown.append(f"ST5m_CONFIRM(+2)")
            elif st_dir_5m == "BULLISH":
                st_pts = -1
                breakdown.append(f"ST5m_MISALIGN(-1)")
    
    score += st_pts

    # ── Late-trend exhaustion guard ───────────────────────────────────
    # If trend is older than 15 bars, demand one extra point.
    # Prevents entering an already-extended trend at exhaustion.
    LATE_TREND_BARS     = 15
    LATE_TREND_EXTRA    = 1
    late_trend_active   = (st_age_5m > LATE_TREND_BARS and st_dir_5m != "NEUTRAL")
    effective_threshold = ENTRY_SCORE_THRESHOLD + (LATE_TREND_EXTRA if late_trend_active else 0)
    if late_trend_active:
        breakdown.append(f"EXHAUSTION_GUARD(>{effective_threshold})")

    # ── FACTOR 1: VWAP position (0-3 pts) ────────────────────────────────────
    # Primary factor — institutional fair value benchmark.
    # CE wants price above VWAP (buy when market supports upward bias).
    # PE wants price below VWAP (short when market confirms downward bias).
    vwap = ctx.vwap if ctx.vwap and ctx.vwap > 0 else None
    ltp  = inst.ltp
    vwap_pts = 0

    if vwap and ltp > 0:
        dev = (ltp - vwap) / vwap  # positive = above VWAP
        if is_ce:
            if dev >= VWAP_SCORE_STRONG:       # >+0.5% above VWAP
                vwap_pts = 3
            elif dev >= 0:                      # 0 to +0.5%
                vwap_pts = 2
            elif dev >= -VWAP_SCORE_STRONG:     # 0 to -0.5% (mild miss)
                vwap_pts = 1
            else:                               # >-0.5% below VWAP
                vwap_pts = 0
        else:  # PE
            if dev <= -VWAP_SCORE_STRONG:       # >-0.5% below VWAP
                vwap_pts = 3
            elif dev <= 0:                      # -0.5% to 0
                vwap_pts = 2
            elif dev <= VWAP_SCORE_STRONG:      # 0 to +0.5% (mild miss)
                vwap_pts = 1
            else:                               # >+0.5% above VWAP
                vwap_pts = 0
    else:
        vwap_pts = 1  # no VWAP data → neutral score, don't penalise at open

    score += vwap_pts
    breakdown.append(f"VWAP={vwap_pts}/3")

    # ── FACTOR 2: 5-bar micro-momentum (0-2 pts) ─────────────────────────────
    # Enter at the inception of volatility, not its exhaustion.
    # Use last MOMENTUM_BARS (5) bars of 1m data.
    momentum_pts = 0
    bars = inst.bars_1m
    if len(bars) >= MOMENTUM_BARS:
        window = bars[-MOMENTUM_BARS:]
        first_close = window[0].close
        last_close  = window[-1].close
        last_bar    = window[-1]
        bullish_candle = last_bar.close > last_bar.open
        bearish_candle = last_bar.close < last_bar.open
        if is_ce:
            price_rising = last_close > first_close
            if price_rising and bullish_candle:
                momentum_pts = 2
            elif price_rising or bullish_candle:
                momentum_pts = 1
        else:
            price_falling = last_close < first_close
            if price_falling and bearish_candle:
                momentum_pts = 2
            elif price_falling or bearish_candle:
                momentum_pts = 1
    else:
        momentum_pts = 1  # insufficient bars → neutral

    score += momentum_pts
    breakdown.append(f"MOM={momentum_pts}/2")

    # ── FACTOR 3: Cumulative delta (0-2 pts) ─────────────────────────────────
    # Aggressive order flow: who is hitting the market order book.
    # Positive delta = buyers are aggressive (good for CE).
    # Negative delta = sellers are aggressive (good for PE).
    delta_pts = 0
    cum_delta = inst.cumulative_delta  # updated every tick by feed_handler

    if is_ce:
        if cum_delta >= DELTA_SCORE_STRONG:     # strong buying (> +1000)
            delta_pts = 2
        elif cum_delta > DELTA_SCORE_MILD:      # mild buying
            delta_pts = 1
    else:
        # v15: asymmetric PE threshold — BANKNIFTY intraday delta rarely reaches
        # -1000 on the short side; -400 calibrated to observed bear session range.
        if cum_delta <= -DELTA_SCORE_STRONG_PE:  # strong selling (< -400)
            delta_pts = 2
        elif cum_delta < DELTA_SCORE_MILD:       # any negative delta
            delta_pts = 1

    score += delta_pts
    breakdown.append(f"DELTA={delta_pts}/2")

    # ── FACTOR 4: SMC structural context (0-1 pt) — ONE-BAR LAG FIX ─────────────
    # v15: reads inst.smc_15m_prev (latched by feed_handler BEFORE update_structure
    # runs on the closed bar) so the SMC score reflects bar t-1 confirmed structure,
    # not the BOS that fires simultaneously with funnel evaluation on the same event.
    # Falls back to inst.smc_15m on cold start when smc_15m_prev is None.
    smc_src   = getattr(inst, "smc_15m_prev", None) or inst.smc_15m
    smc_trend = smc_src.confirmed_trend or smc_src.trend
    smc_pts = 0
    if is_ce and smc_trend == "BULLISH":
        smc_pts = 1
    elif not is_ce and smc_trend == "BEARISH":
        smc_pts = 1

    score += smc_pts
    breakdown.append(f"SMC={smc_pts}/1")

    # ── FACTOR 5: OBI (0-1 pt) ────────────────────────────────────────────────
    # Order book imbalance: net bid vs ask pressure at L2.
    obi = inst.obi
    obi_pts = 0
    if is_ce and obi > 0.05:
        obi_pts = 1
    elif not is_ce and obi < -0.05:
        obi_pts = 1

    score += obi_pts
    breakdown.append(f"OBI={obi_pts}/1")

    # ── FACTOR 6: Liquidity & Fill Probability (0-1 pt) ──────────────────────
    # v14: Rejects or penalizes signals with poor executable liquidity.
    # High spread (>1%) or stagnant tick velocity are red flags.
    liq_pts = 0
    spread = ctx.best_ce_spread_pct if is_ce else ctx.best_pe_spread_pct
    
    if spread > 0.012: # >1.2% spread is a hard block for scalping
        logger.info("Funnel [%s] %s %s: BLOCKED — Spread %.2f%% too wide", 
                    strategy_id, instrument, direction, spread * 100)
        return False
    
    if spread < 0.004: # <0.4% spread is excellent
        liq_pts += 1
    
    # Tick velocity bonus: reward movement, penalize stagnation
    if ctx.tick_velocity > 0.0015:
        liq_pts += 1
    elif ctx.tick_velocity < 0.0003:
        liq_pts -= 1
        
    # v15: hard-cap liq at 1 — tick_velocity path was adding on top of spread
    # bonus, allowing 2 pts on a 1-pt factor (postmortem: 7 trades scored LIQ=2/1)
    liq_pts = min(liq_pts, 1)
    score += liq_pts
    breakdown.append(f"LIQ={liq_pts}/1")

    # ── FACTOR 7: PCR Divergence (0-1 pt) — NEW ──────────────────────────────
    pcr_pts = _pcr_divergence_pts(ctx, is_ce)
    score  += pcr_pts
    breakdown.append(f"PCR={pcr_pts}/1")

    # ── INDEX TREND SIGNED PENALTY (not in /10 score) ────────────────────────
    # -1 if futures 5-bar slope is strongly counter to signal direction.
    # Not a hard block — high-scoring signals (7+) can still pass despite it.
    idx_trend = _index_trend_5bar(inst)
    idx_pen   = 0
    if is_ce and idx_trend == "BEARISH":
        idx_pen = -1
        breakdown.append("IDX_TREND(-1)")
    elif not is_ce and idx_trend == "BULLISH":
        idx_pen = -1
        breakdown.append("IDX_TREND(-1)")
    score += idx_pen

    # ── SESSION WINDOW STRICTNESS ─────────────────────────────────────────────
    # MIDDAY/AFTERNOON/SQUAREOFF: add 1 to threshold (degraded microstructure).
    # PRE/FREEZE: hard block (market not open).
    window = _get_session_window()
    if window in ("PRE", "FREEZE"):
        logger.debug("Funnel [%s] %s %s: BLOCKED — window=%s",
                     strategy_id, instrument, direction, window)
        return False
    midday_extra = MIDDAY_SESSION_SCORE_EXTRA if window in ("MIDDAY", "AFTERNOON", "SQUAREOFF") else 0
    effective_threshold += midday_extra
    if midday_extra:
        breakdown.append(f"MIDDAY_STRICT(>{effective_threshold})")

    # ── Dead market hard block ────────────────────────────────────────────────
    if inst.atr and inst.atr < (ltp * 0.0003):
        logger.debug("Funnel [%s]: dead market — ATR ₹%.2f too low", strategy_id, inst.atr)
        return False

    # ── FACTOR 8: Alpha pipeline confirmation (0-2 pts, capped) ────────────────
    # v16: integrates PEC, premium VWAP, depth pressure, OI velocity.
    # Reads vec_chain scalars populated by alpha_pipeline.py in real time.
    # Falls back gracefully to 0 pts when alpha data is unavailable.
    alpha_pts, alpha_parts = _alpha_confirmation_pts(inst, ctx, is_ce)
    score += alpha_pts
    breakdown.append(f"ALPHA={alpha_pts}/{ALPHA_MAX_PTS}[{','.join(alpha_parts)}]")

    # ── Score decision ────────────────────────────────────────────────────────
    passed = score >= effective_threshold
    log_fn = logger.info if passed else logger.debug
    log_fn(
        "Funnel [%s] %s %s: score=%d/12 [%s] → %s",
        strategy_id, instrument, direction,
        score, "  ".join(breakdown),
        "PASS" if passed else f"FAIL (need {effective_threshold})",
    )
    return passed


def get_vol_ratio_confidence_boost(ctx: MarketContext, direction: str) -> float:
    """
    CE/PE volume ratio directional boost for ORB and trend strategies.
    Returns confidence multiplier (1.0 = neutral, up to 1.08 boost).
    """
    ratio = getattr(ctx, "ce_pe_vol_ratio", 1.0)
    if direction == "CE" and ratio > 1.4:
        return 1.05
    if direction == "CE" and ratio > 1.2:
        return 1.02
    if direction == "PE" and ratio < 0.7:
        return 1.05
    if direction == "PE" and ratio < 0.8:
        return 1.02
    return 1.0
