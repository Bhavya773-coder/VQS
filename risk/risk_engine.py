"""
risk_engine.py — Layer 4.

v6 (post-live audit fixes + alpha expansion):
  FIX 1: RISK_PCT_TRADE_2 = 1.0% — second-position sizing now produces ≥1 lot
  FIX 2: T1 targets via get_t1_rr() use v6 values (VWAP/TRENDING 1.5R)
  FIX 3: max hold via get_max_hold_bars(strategy, regime) — VWAP/TRENDING=30
  FIX 4: TSL step size = get_tsl_step_pct(regime) — TRENDING=8%, SPIKE=4%
  FIX 5: OTM entry guard — entry_prem must be ≥ ATM_GUARD_PCT × ATM ltp
  NEW D: Instrument lock — no same-instrument+direction re-entry while open
  NEW A: Trend strength gate — min BOS confirmations before trend entry
  NEW E: TSL acceleration — step halves above TRAILING_TSL_ACCEL_THRESHOLD
"""
from __future__ import annotations
import logging
from datetime import datetime, time
from typing import Optional

from core.config import (
    TOTAL_CAPITAL, RISK_PCT_PER_TRADE, RISK_PCT_TRADE_2,
    DAILY_DRAWDOWN_KILL_PCT, VIX_LOT_CAPS,
    VIX_DISABLE_CONCURRENT_ABOVE,
    SL_PREMIUM_PCT, SL_PREMIUM_PCT_EXPIRY_PM,
    MIN_CONFIDENCE_TRENDING, MIN_CONFIDENCE_SPIKE, SESSION, INSTRUMENTS,
    MAX_SAME_DIRECTION_POSITIONS, ALLOW_HEDGE_OPPOSITE_DIRECTION,
    EXPIRY_PM_MAX_LOTS, is_expiry_afternoon, expiry_no_new_entries,
    SLIPPAGE_PCT_BY_WINDOW, SLIPPAGE_EXPIRY_MULTIPLIER,
    NET_DELTA_CAP, MIN_CONF_BY_STRATEGY,
    TSL_TICK_ADVANCE, MOMENTUM_CONFIRM_BARS, MOMENTUM_CONFIRM_ATR_MULT,
    get_sl_atr_mult, get_t1_rr, get_t2_rr, get_tsl_step_pct, get_max_hold_bars,
    T2_LEG_ENABLED, MAX_SL_PREMIUM_PCT,
    TSL_ZONE2_PCT, TSL_ZONE3_PCT, TSL_ZONE2_LOCK, TSL_ZONE3_TRAIL,
    TSL_USE_LIMIT_FROM_ZONE2, MEAN_REV_CHOCH_COOLING_BARS,
    T1_RR_EXPIRY, TSL_ZONE3_TRAIL_EXPIRY, MAX_HOLD_BARS_EXPIRY,
    MAX_LOTS_OVERRIDE, is_expiry_day,
    TSL_MODIFY_RETRY_BAND, SNAP_TRIGGER_PCT, SNAP_EXIT_FRACTION,
    SNAP_LIMIT_PCT, SNAP_BREAKEVEN_LOCK,
    SNAP_TRIGGER_PCT_EXPIRY_PM, SNAP_EXIT_FRACTION_EXPIRY_PM,
    SNAP_BREAKEVEN_LOCK_EXPIRY_PM,
    ALPHA_OI_VEL_UNWIND_THRESHOLD,
    TSL_MILESTONE1_PCT, TSL_BREAKEVEN_LOCK,  # legacy aliases
    ATM_GUARD_PCT, ATM_GUARD_ENABLED, INSTRUMENT_LOCK_WHILE_OPEN,
    CHAIN_STALENESS_SECONDS,           # v15: OTM guard skips stale ATM reference
    TREND_STRENGTH_MIN_BOS, TREND_STRENGTH_ENABLED,
    TRAILING_TSL_ACCEL_THRESHOLD, TRAILING_TSL_ACCEL_MULTIPLIER,
)
from core.event_bus import bus, Topics, Event
from core.market_state import MarketState
from core.signal import Signal
from core.session_manager import current_window
from utils.performance_tracker import is_paused

logger = logging.getLogger(__name__)
state  = MarketState()

_direction_exposure: dict[str, int] = {"CE": 0, "PE": 0}
_portfolio_delta: float = 0.0


def _recalculate_exposure() -> None:
    global _portfolio_delta
    _direction_exposure["CE"] = 0
    _direction_exposure["PE"] = 0
    _portfolio_delta = 0.0
    for tid, pos in state.open_positions.items():
        sig = pos["signal"]
        if isinstance(sig, dict):
            sig = Signal.from_dict(sig)
        _direction_exposure[sig.direction] = _direction_exposure.get(sig.direction, 0) + 1
        from core.market_data import get_context
        ctx = get_context(sig.instrument)
        d = (ctx.best_ce_delta if sig.direction == "CE" else -ctx.best_pe_delta)
        _portfolio_delta += d
    _portfolio_delta = round(_portfolio_delta, 4)
    logger.info("RiskEngine: Recovered exposure CE=%d PE=%d PortfolioDelta=%.3f",
                _direction_exposure["CE"], _direction_exposure["PE"], _portfolio_delta)


def _instrument_has_open_position(instrument: str, direction: str) -> bool:
    """NEW D: Return True if any open position matches instrument + direction."""
    for tid, pos in state.open_positions.items():
        sig = pos["signal"]
        p_inst = sig.instrument if hasattr(sig, "instrument") else sig.get("instrument")
        p_dir  = sig.direction  if hasattr(sig, "direction")  else sig.get("direction")
        if p_inst == instrument and p_dir == direction:
            return True
    return False


def _check_trend_strength(signal: Signal) -> bool:
    """
    Trend strength gate (symmetric for CE and PE).
    For trend-following strategies (VWAP, ORB, EMA), require SMC BOS confirmation.

    PE asymmetry fix: PE signals in a BEARISH 15m trend that just had a Bullish CHoCH
    should not be blocked — the CHoCH may be a short-term bounce in a larger downtrend.
    Allow PE trades with bos_count = 0 if:
      - 15m trend was BEARISH before the CHoCH
      - The CHoCH candle is the first bar of a potential reversal (unconfirmed)
      - Price is still below the CHoCH level
    This prevents the 12-May pattern where 5 bearish BOS were overridden by 1 bullish CHoCH.
    """
    if not TREND_STRENGTH_ENABLED:
        return True
    trend_strategies = {"VWAP", "ORB", "EMA"}
    if signal.strategy_id not in trend_strategies:
        return True

    inst = state.get(signal.instrument)
    smc  = inst.smc_15m

    bos_count = getattr(smc, "bos_count_since_choch", 0)

    # PE special case: if the CHoCH that reset bos_count was BULLISH (reversal candle
    # in a downtrend), allow PE to continue with bos_count = 0 for up to 5 bars.
    # This prevents a single bounce candle from blocking PE for 10+ bars.
    if signal.direction == "PE" and bos_count == 0:
        choch_dir = getattr(smc, "change_of_character_direction", "")
        # If the CHoCH that just fired was bullish (price briefly reversed up),
        # PE is still valid — we're in a downtrend with a minor bounce
        if choch_dir in ("BULLISH", ""):  # empty = CHoCH direction unknown
            # Check if the overall context is still bearish (5+ prior bearish BOS)
            # by looking at whether price is below VWAP
            from core.market_data import get_context
            ctx = get_context(signal.instrument)
            if ctx.ltp < ctx.vwap:
                logger.debug(
                    "TrendStrength PE: allowing PE despite bos_count=0 — price %.2f < vwap %.2f "
                    "(recent CHoCH likely minor bounce in downtrend)",
                    ctx.ltp, ctx.vwap,
                )
                return True  # PE allowed

    if bos_count < TREND_STRENGTH_MIN_BOS:
        logger.debug(
            "TrendStrength: %s %s blocked — bos_count=%d < min=%d",
            signal.strategy_id, signal.direction, bos_count, TREND_STRENGTH_MIN_BOS,
        )
        return False
    return True


async def on_signal(event: Event) -> None:
    signal: Signal = event.payload
    now = datetime.now()
    t   = now.time()

    if state.kill_switch_active:
        logger.warning("Kill switch active — rejected: %s", signal.strategy_id)
        return

    if is_paused(signal.strategy_id):
        logger.info("Strategy %s PAUSED — rejected", signal.strategy_id)
        return

    if _vix_circuit_armed:
        logger.info("VIX circuit armed — no new signals")
        return

    kill_threshold = TOTAL_CAPITAL * DAILY_DRAWDOWN_KILL_PCT
    if abs(min(state.session_pnl, 0)) >= kill_threshold:
        state.kill_switch_active = True
        logger.critical("KILL SWITCH — P&L ₹%.2f (limit ₹%.2f)",
                        state.session_pnl, -kill_threshold)
        await bus.publish(Topics.KILL_SWITCH, {"reason": "daily_drawdown"},
                          source="risk_engine")
        return

    if state.regime not in signal.regime_required:
        return

    # Regime quality gate — checks CHoCH cooling + quality score
    try:
        from utils.regime_guard import is_tradeable as _is_tradeable
        if not _is_tradeable(signal.instrument):
            logger.debug("RegimeGuard: %s %s blocked — regime quality insufficient",
                         signal.strategy_id, signal.instrument)
            return
    except Exception:
        pass  # never block on guard failure

    # ── Confidence adjustment from ensemble + PCR ─────────────────────────────
    from core.market_data import get_context as _ctx_fn
    _sctx = _ctx_fn(signal.instrument)
    _ens_mult = _sctx.strategy_confidence_mult.get(signal.strategy_id, 1.0)
    if _ens_mult != 1.0:
        signal.confidence = round(signal.confidence * _ens_mult, 4)
    if _sctx.pcr_bias_mult != 1.0:
        signal.confidence = round(signal.confidence * _sctx.pcr_bias_mult, 4)

    inst_for_bias = state.get(signal.instrument)
    if inst_for_bias.bearish_bias:
        if signal.direction == "CE":
            # Bearish day confirmed — CE confidence reduced
            signal.confidence = round(signal.confidence * 0.80, 4)
        elif signal.direction == "PE":
            # Bearish day confirmed — PE confidence BOOSTED (was missing, caused PE starvation)
            signal.confidence = round(signal.confidence * 1.15, 4)
    elif getattr(inst_for_bias, "bullish_bias", False):
        if signal.direction == "CE":
            # Bullish day confirmed — CE confidence BOOSTED
            signal.confidence = round(signal.confidence * 1.15, 4)
        elif signal.direction == "PE":
            # Bullish day confirmed — PE confidence reduced
            signal.confidence = round(signal.confidence * 0.80, 4)
    else:
        # Bullish/neutral bias — PE gets mild haircut if PCR suggests no put accumulation
        if signal.direction == "PE":
            pcr = inst_for_bias.pcr
            if pcr < 0.70 and inst_for_bias.total_oi > inst_for_bias.prev_oi:
                signal.confidence = round(signal.confidence * 0.85, 4)  # was 0.80

    # Global bias applied DIRECTIONALLY:
    # Positive bias (gap-up) → boosts CE, reduces PE
    # Negative bias (gap-down) → boosts PE, reduces CE
    # Previously applied uniformly — cut ALL signals on bearish days, including PE.
    # That was a logic inversion: gap-down should help PE, not hurt it.
    if state.global_bias != 0.0:
        if signal.direction == "CE":
            # CE benefits from bullish bias, hurt by bearish bias
            signal.confidence = round(signal.confidence * (1 + state.global_bias), 4)
        else:
            # PE benefits from bearish bias (negative global_bias → positive for PE)
            signal.confidence = round(signal.confidence * (1 - state.global_bias), 4)
        signal.confidence = max(0.0, min(1.0, signal.confidence))

    # ── Multi-index alignment ──────────────────────────────────────────────────
    if not _is_aligned_with_market(signal):
        logger.info("Signal Funnel: %s %s blocked — multi-index misalignment",
                    signal.strategy_id, signal.direction)
        return

    # ── Microstructure: scoring already handled in signal_funnel.py (v12) ───────
    # The old hard-block gate (cum_delta < -2000 OR obi < -0.30) is REMOVED.
    # Reason: signal_funnel.py v12 already scores delta (0-2 pts) and OBI (0-1 pt)
    # as part of the weighted council model. A signal only reaches here if it
    # scored >= 4/9 — meaning delta and OBI were already evaluated.
    # Applying a second hard-block here created a double-gate that was:
    #   - Blocking signals on every single day (CE with OBI < -0.30 is common)
    #   - Contradicting the scoring model (signal scored 6/9 but then hard-blocked)
    # The log shows this killed 3 signals today including a 7/9 VWAP CE at 09:08.
    # Removed. The scoring threshold (4/9) is the sole microstructure gate.
    inst = state.get(signal.instrument)  # still needed for subsequent checks

    # ── Confidence threshold ───────────────────────────────────────────────────
    min_conf = MIN_CONF_BY_STRATEGY.get(signal.strategy_id)
    if min_conf is None:
        min_conf = MIN_CONFIDENCE_SPIKE if state.regime == "SPIKE" else MIN_CONFIDENCE_TRENDING
    if signal.confidence < min_conf:
        logger.info("Signal Funnel: %s %s rejected — conf %.3f < %.2f",
                    signal.strategy_id, signal.direction, signal.confidence, min_conf)
        return

    # ── VIX concurrent cap ────────────────────────────────────────────────────
    open_count = len(state.open_positions)
    if state.vix > VIX_DISABLE_CONCURRENT_ABOVE and open_count > 0:
        return

    # ── NEW D: Instrument lock ─────────────────────────────────────────────────
    # Block same instrument + direction re-entry while a position is already open.
    # Prevents T3-style duplicate entries that dilute capital and add noise.
    if INSTRUMENT_LOCK_WHILE_OPEN and _instrument_has_open_position(
        signal.instrument, signal.direction
    ):
        logger.info(
            "InstrumentLock: %s %s %s blocked — position already open in this instrument+direction",
            signal.strategy_id, signal.instrument, signal.direction,
        )
        return

    # ── Direction exposure cap ─────────────────────────────────────────────────
    same_dir = _direction_exposure.get(signal.direction, 0)
    if same_dir >= MAX_SAME_DIRECTION_POSITIONS:
        opp = "PE" if signal.direction == "CE" else "CE"
        opp_count = _direction_exposure.get(opp, 0)
        if not (ALLOW_HEDGE_OPPOSITE_DIRECTION and opp_count > 0):
            return

    # ── Delta cap ─────────────────────────────────────────────────────────────
    from core.market_data import get_context as _get_ctx
    _ctx = _get_ctx(signal.instrument)
    signal_delta = (_ctx.best_ce_delta if signal.direction == "CE"
                    else -_ctx.best_pe_delta)
    if abs(_portfolio_delta + signal_delta) > NET_DELTA_CAP:
        return

    if expiry_no_new_entries(signal.instrument, t, now.date()):
        return

    # ── NEW A: Trend strength gate ─────────────────────────────────────────────
    if not _check_trend_strength(signal):
        return

    # ── MEAN_REV extended CHoCH cooling ────────────────────────────────────────
    # 11-May T3: CHoCH at 12:32, cooling expired at 12:42 (10 bars), MEAN_REV CE
    # approved at 13:03 during an active trend transition → hit SL in 3 bars.
    # MEAN_REV CE entries require more confirmation than trend-following strategies.
    # Extended to MEAN_REV_CHOCH_COOLING_BARS=15 specifically for MEAN_REV.
    if signal.strategy_id == "MEAN_REV":
        try:
            from utils.regime_guard import get_regime_quality as _rq, _choch_cooldown as _cc
            cooling_remaining = _cc.get(signal.instrument, 0)
            if cooling_remaining > 0:
                extended_cooling = max(0, cooling_remaining - (15 - 10))
                if extended_cooling > 0:
                    logger.debug(
                        "MEAN_REV extended CHoCH cooling: %s %d bars remaining",
                        signal.instrument, cooling_remaining,
                    )
                    return
        except Exception:
            pass

    # ── FIX 5: OTM entry guard  (v15: chain-staleness bypass) ───────────────────
    # During fast market moves, the 3-min chain refresh lag causes stale strike
    # selection. If entry_prem is < ATM_GUARD_PCT × current ATM ltp, the selected
    # option is too OTM — reject the signal.
    #
    # v15 forensics finding (25-May): at 10:29 MEAN_REV BANKNIFTY CE score=7/12
    # was blocked because ctx.timestamp was 3 seconds BEFORE the chain refresh
    # that showed the correct ATM. entry=₹293.15 was compared against the stale
    # ATM CE=₹354.15 (chain refreshed 18s later), yielding 293 < 0.85×354 = 301.
    # The actual ATM at signal time was CE=₹296.50 → 293 < 0.85×296 = 252: PASSES.
    #
    # Fix: if ctx.timestamp is older than CHAIN_STALENESS_SECONDS, bypass the
    # guard entirely. A stale chain cannot give a reliable ATM reference, and
    # the signal's own entry_premium (derived from live ticks) is more accurate.
    if ATM_GUARD_ENABLED:
        ctx_atm    = _get_ctx(signal.instrument)
        atm_ltp    = (ctx_atm.best_ce_ltp if signal.direction == "CE"
                      else ctx_atm.best_pe_ltp)

        # Check chain age
        chain_ts   = ctx_atm.timestamp
        chain_age  = ((datetime.now() - chain_ts).total_seconds()
                      if chain_ts else float("inf"))

        if chain_age > CHAIN_STALENESS_SECONDS:
            # Chain is stale — cannot trust ATM reference; skip guard
            logger.info(
                "OTM Guard BYPASSED: %s %s chain age=%.0fs > %ds (stale ATM). "
                "entry=₹%.2f accepted on live-tick basis.",
                signal.instrument, signal.direction,
                chain_age, CHAIN_STALENESS_SECONDS,
                signal.entry_premium,
            )
        elif atm_ltp > 0 and signal.entry_premium < atm_ltp * ATM_GUARD_PCT:
            logger.info(
                "OTM Guard: %s %s %s entry=₹%.2f < %.0f%% of ATM=₹%.2f — "
                "rejected (stale strike, chain_age=%.0fs)",
                signal.strategy_id, signal.instrument, signal.direction,
                signal.entry_premium, ATM_GUARD_PCT * 100, atm_ltp, chain_age,
            )
            return

    # ── Unified SL computation ─────────────────────────────────────────────────
    from core.market_data import get_context as _get_ctx_sizing
    ctx_sizing = _get_ctx_sizing(signal.instrument)
    current_delta = (ctx_sizing.best_ce_delta if signal.direction == "CE"
                     else ctx_sizing.best_pe_delta)

    if signal.strategy_id == "GAMMA_SQUEEZE":
        # Tight 40% premium stop loss
        signal.sl_premium = round(signal.entry_premium * 0.60, 2)
        logger.info("GAMMA_SQUEEZE: premium SL set to 40%% distance: ₹%.2f", signal.sl_premium)
    elif getattr(signal, "sl_distance_index", None) is not None:
        derived_sl = round(signal.entry_premium - (signal.sl_distance_index * current_delta), 2)
        signal.sl_premium = max(derived_sl, signal.entry_premium * (1 - MAX_SL_PREMIUM_PCT))
        logger.info("SL unified: index_dist=%.2f → sl=₹%.2f (delta=%.3f)",
                    signal.sl_distance_index, signal.sl_premium, current_delta)

    is_exp_pm = is_expiry_afternoon(signal.instrument, t, now.date())
    sl_table  = SL_PREMIUM_PCT_EXPIRY_PM if is_exp_pm else SL_PREMIUM_PCT
    sl_pct    = sl_table.get(state.regime, 0.40)
    pct_floor = round(signal.entry_premium * (1 - sl_pct), 2)
    if signal.strategy_id != "GAMMA_SQUEEZE" and pct_floor > signal.sl_premium:
        logger.info("Risk Guard: SL tightened ₹%.2f → ₹%.2f (%.0f%% cap)",
                    signal.sl_premium, pct_floor, sl_pct * 100)
        signal.sl_premium = pct_floor

    sl_points = signal.entry_premium - signal.sl_premium
    if sl_points <= 0:
        logger.warning("Signal %s zero SL — rejected", signal.strategy_id)
        return

    # ── FIX 2: Regime + strategy aware T1/T2. Expiry-adjusted (v9) ──────────
    if signal.strategy_id == "GAMMA_SQUEEZE":
        signal.t1_premium = round(signal.entry_premium * 1.80, 2)  # Target 1: +80%
        signal.t2_premium = round(signal.entry_premium * 3.50, 2)  # Target 2: +250%
        t1_rr = 2.0
        t2_rr = 6.25
        logger.info("GAMMA_SQUEEZE: Targets set to T1(80%%)=₹%.2f, T2(250%%)=₹%.2f",
                    signal.t1_premium, signal.t2_premium)
    else:
        t1_rr = get_t1_rr(state.regime, signal.strategy_id)
        t2_rr = get_t2_rr(state.regime)
        t1_rr = round(t1_rr * _sctx.target_rr_t1 / 1.20, 2)
        t2_rr = round(t2_rr * _sctx.target_rr_t2 / 2.20, 2)
        # On expiry day: use T1_RR_EXPIRY=1.0 — book T1 faster before theta eats premium
        if is_expiry_day(signal.instrument, now.date()):
            t1_rr = T1_RR_EXPIRY
            logger.info("EXPIRY DAY: T1 R:R overridden to %.1fR", t1_rr)
        signal.t1_premium = round(signal.entry_premium + sl_points * t1_rr, 2)
        signal.t2_premium = round(signal.entry_premium + sl_points * t2_rr, 2)

    # T1 soft-cap: T1 cannot exceed entry + TSL_MILESTONE1_PCT * 3.5
    # Cap ensures partial booking happens within the milestone window.
    if signal.strategy_id != "GAMMA_SQUEEZE":
        t1_softcap = round(signal.entry_premium * (1 + TSL_MILESTONE1_PCT * 3.5), 2)
        if signal.t1_premium > t1_softcap:
            logger.info("T1 soft-cap applied: ₹%.2f → ₹%.2f (%.0f%% cap)",
                        signal.t1_premium, t1_softcap, TSL_MILESTONE1_PCT * 3.5 * 100)
            signal.t1_premium = t1_softcap

    logger.info("Targets: entry=₹%.2f sl=₹%.2f t1=₹%.2f(%.1fR) t2=₹%.2f(%.1fR)",
                signal.entry_premium, signal.sl_premium,
                signal.t1_premium, t1_rr, signal.t2_premium, t2_rr)

    # ── FIX 1: Position sizing (RISK_PCT_TRADE_2 now 1.0%) ────────────────────
    risk_budget = (
        TOTAL_CAPITAL * RISK_PCT_PER_TRADE if open_count == 0
        else TOTAL_CAPITAL * RISK_PCT_TRADE_2
    )
    vix_cap  = _vix_lot_cap(state.vix)
    lot_size = INSTRUMENTS[signal.instrument]["lot_size"]

    raw_lots   = max(1, round(risk_budget / (sl_points * lot_size)))
    sized_lots = max(1, min(raw_lots, vix_cap, MAX_LOTS_OVERRIDE))

    if signal.strategy_id == "GAMMA_SQUEEZE":
        sized_lots = min(sized_lots, 2)  # Strict lottery sizing cap of 2 lots
    elif is_exp_pm:
        sized_lots = min(sized_lots, EXPIRY_PM_MAX_LOTS)

    # v11: REMOVED confidence scaling from lot sizing.
    #
    # Confidence already gates the trade at the top of on_signal (pass/fail).
    # A signal with conf=0.65 passes the MIN_CONF threshold and is approved.
    # Scaling lots by confidence then reduces a 2-lot position to 1-lot, which
    # defeats the entire capital deployment fix — observed across ALL live trades:
    # sized=2, conf=0.65 → round(2×0.65)=round(1.3)=1 → back to 1 lot every time.
    #
    # Capital-driven sizing is cleaner and more transparent:
    #   "2.5% of capital at risk, scaled by VIX and regime, hard ceiling 4 lots."
    # Confidence is the gate. Capital math is the size. Not both.
    final_lots = sized_lots  # pure capital-driven, no confidence scaling

    signal.lot_size   = lot_size
    signal.final_lots = final_lots

    logger.info(
        "Risk APPROVED: %s %s %s | lots=%d conf=%.3f sl_pts=%.2f budget=₹%.0f%s",
        signal.strategy_id, signal.instrument, signal.direction,
        final_lots, signal.confidence, sl_points, risk_budget,
        " [EXPIRY_PM]" if is_exp_pm else "",
    )
    await bus.publish(Topics.ORDER_REQUEST, signal, source="risk_engine")


async def on_fill(event: Event) -> None:
    payload    = event.payload
    trade_id   = payload.get("trade_id")
    signal: Signal = payload.get("signal")
    fill_price = payload.get("fill_price", signal.entry_premium)
    now        = payload.get("timestamp", datetime.now())

    inst = state.get(signal.instrument)
    atr  = inst.atr or 5.0

    # FIX 3 + v9: Store regime-aware max hold bars on fill.
    # On expiry day, cap at MAX_HOLD_BARS_EXPIRY=12 (prevents theta death hold).
    max_hold = get_max_hold_bars(signal.strategy_id, state.regime)
    if is_expiry_day(signal.instrument, now.date()):
        max_hold = min(max_hold, MAX_HOLD_BARS_EXPIRY)
        logger.info("EXPIRY DAY: max_hold capped at %d bars", max_hold)

    pos = state.open_positions.get(trade_id)
    if pos:
        pos.update({
            "phase":             0,
            "peak_premium":      fill_price,
            "hard_sl":           signal.sl_premium,
            "tsl_level":         signal.sl_premium,
            "tsl_broker_step":   0,
            "atr_at_entry":      atr,
            "entry_ts":          now.isoformat() if hasattr(now, "isoformat") else now,
            "remaining_lots":    signal.final_lots,
            "momentum_checked":  False,
            "fill_bar_count":    0,
            "partial_pending_ts": None,
            "max_hold_bars":     max_hold,   # FIX 3: regime-aware, stored at fill time
            "regime_at_entry":   state.regime,
        })
        state.save_state()

    global _portfolio_delta
    _direction_exposure[signal.direction] = _direction_exposure.get(signal.direction, 0) + 1
    from core.market_data import get_context as _gctx
    _fill_ctx = _gctx(signal.instrument)
    _fill_delta = (_fill_ctx.best_ce_delta if signal.direction == "CE"
                   else -_fill_ctx.best_pe_delta)
    _portfolio_delta = round(_portfolio_delta + _fill_delta, 4)
    logger.info("TSL init trade=%s entry=₹%.2f hard_sl=₹%.2f lots=%d max_hold=%dbars regime=%s",
                trade_id, signal.entry_premium, signal.sl_premium,
                signal.final_lots, max_hold, state.regime)


async def on_bar_close(event: Event) -> None:
    """
    Exit governance — strict four-layer hierarchy. No layer can be
    overridden by a lower layer. Each check is a hard gate: if it fires,
    processing stops for this bar and this trade.

    Layer 0 — Kill/circuit exits     (set elsewhere, guarded at entry of loop)
    Layer 1 — Hard risk exits         hard_exit_time | hard_sl (via on_tick)
    Layer 2 — Time-based exits        max_hold (only if T1 not yet hit)
    Layer 3 — Profit-lock exits       TSL milestone ladder | T1 partial
    Layer 4 — Strategy exits          momentum_confirm (only if not profitable)

    Removed conflicts vs previous version:
      - squareoff_ATR_floor: deleted — milestone ladder supersedes it
      - bar_close SL check: deleted — on_tick handles it tick-by-tick
      - max_hold now skipped when T1 already hit (TSL manages remainder)
      - momentum_confirm skipped when trade is already profitable
    """
    now: datetime = event.payload.get("bar").timestamp
    t = now.time()
    hard_exit_time = time(
        int(SESSION["hard_exit"].split(":")[0]),
        int(SESSION["hard_exit"].split(":")[1]),
    )
    symbol: str = event.payload.get("symbol")

    for trade_id, pos in list(state.open_positions.items()):
        sig_data = pos["signal"]
        sig = Signal.from_dict(sig_data) if isinstance(sig_data, dict) else sig_data
        if sig.instrument != symbol:
            continue
        if pos.get("closing", False):
            continue

        # ── Partial exit watchdog (housekeeping, not an exit trigger) ──────────
        if pos.get("status") == "partial_exit_pending":
            pending_ts = pos.get("partial_pending_ts")
            if pending_ts:
                age = (now - datetime.fromisoformat(pending_ts)).total_seconds()
                if age > 30:
                    logger.critical(
                        "WATCHDOG: trade %s stuck partial_exit_pending %.0fs — resetting",
                        trade_id, age,
                    )
                    pos["status"] = "open"
                    pos["partial_pending_ts"] = None
                    state.save_state()
            continue

        # ── Increment bar counter (used by max_hold and momentum) ──────────────
        pos["fill_bar_count"] = pos.get("fill_bar_count", 0) + 1
        state.save_state()

        # ── Get current option premium ─────────────────────────────────────────
        inst = state.get(sig.instrument)
        opt_premium = _get_option_premium(sig, inst)
        if opt_premium <= 0:
            # FIX: same fallback as on_tick — use best_ltp before falling back to entry
            direction = sig.direction if hasattr(sig, "direction") else sig.get("direction")
            from core.market_data import get_context as _gc2
            _ctx2 = _gc2(sig.instrument if hasattr(sig, "instrument") else sig.get("instrument"))
            opt_premium = ((_ctx2.best_ce_ltp if direction == "CE" else _ctx2.best_pe_ltp)
                           or pos.get("entry_premium", sig.entry_premium))

        if opt_premium > pos.get("peak_premium", 0):
            pos["peak_premium"] = opt_premium
            state.save_state()

        entry_prem = pos.get("entry_premium", sig.entry_premium)

        # ══════════════════════════════════════════════════════════════════════
        # LAYER 1: HARD RISK EXITS — always override everything
        # ══════════════════════════════════════════════════════════════════════

        # 1a. Hard exit time (15:20) — absolute session end
        if t >= hard_exit_time:
            logger.info("EXIT L1: hard_exit_time %s", trade_id)
            await _close_trade(trade_id, "hard_exit_time")
            continue

        # 1b. Hard SL check handled tick-by-tick in on_tick.
        #     No duplicate check here — on_tick already fires before bar close.

        # ══════════════════════════════════════════════════════════════════════
        # LAYER 2: TIME-BASED EXITS — only if profit-lock has not taken over
        # ══════════════════════════════════════════════════════════════════════

        # 2a. Max hold — only fires if T1 has NOT been hit.
        #     Once T1 hits, the TSL ladder manages the remaining position.
        #     Applying max_hold on top of an active TSL would cut a winner short.
        #
        # FIX 3: Conditional max_hold based on SuperTrend alignment.
        # Aligned = extension (1.5x), Misaligned = tightening (0.7x).
        st_dir = inst.supertrend_direction
        direction = sig.direction if hasattr(sig, "direction") else sig.get("direction")
        st_aligned = (direction == "CE" and st_dir == "BULLISH") or (direction == "PE" and st_dir == "BEARISH")
        
        base_max_hold = pos.get("max_hold_bars", get_max_hold_bars(sig.strategy_id, state.regime))
        effective_max_hold = int(base_max_hold * 1.5) if st_aligned else int(base_max_hold * 0.7)

        t1_already_hit = pos.get("t1_hit", False)
        tsl_active = pos.get("snap_fired", False) or pos.get("phase", 0) >= 2

        if pos["fill_bar_count"] >= effective_max_hold and not t1_already_hit and not tsl_active:
            reason_ext = "aligned" if st_aligned else "misaligned"
            logger.info("EXIT L2: max_hold %s bars=%d/%d (%s, ST=%s)",
                        trade_id, pos["fill_bar_count"], effective_max_hold, reason_ext, st_dir)
            await _close_trade(trade_id, f"max_hold_{effective_max_hold}bars_{reason_ext}")
            continue

        # Extended max_hold when TSL is active — give it 2× time to run
        if pos["fill_bar_count"] >= base_max_hold * 2 and tsl_active:
            logger.info("EXIT L2: extended_max_hold %s bars=%d/%d (TSL was active)",
                        trade_id, pos["fill_bar_count"], base_max_hold * 2)
            await _close_trade(trade_id, f"extended_max_hold_{base_max_hold*2}bars")
            continue

        # 3a. Binary snap — Active (Trailing stop loss / breakeven locking)
        _advance_tsl(trade_id, pos, sig, inst, opt_premium, broker_sync=True)

        # 3b. T1 partial exit — DISABLED (Handled by Server-Side OCO)
        # if not t1_already_hit and opt_premium >= sig.t1_premium:
        #     pos["t1_hit"] = True
        #     state.save_state()
        #     remaining_lots = pos.get("remaining_lots", sig.final_lots)
        #     if remaining_lots > 1:
        #         logger.info("EXIT L3: T1 hit %s ₹%.2f — 50%% partial exit",
        #                     trade_id, opt_premium)
        #         await bus.publish(
        #             Topics.SESSION_EVENT,
        #             {"action": "partial_exit_t1", "trade_id": trade_id, "reason": "T1"},
        #             source="risk_engine",
        #         )
        #     else:
        #         # Single lot: just advance TSL to near T1 to lock in most of the gain
        #         pos["tsl_level"] = max(pos.get("tsl_level", 0),
        #                                round(sig.t1_premium * 0.98, 2))
        #         state.save_state()

        # ══════════════════════════════════════════════════════════════════════
        # LAYER 4: STRATEGY-SPECIFIC EXITS — only if not yet profitable
        # ══════════════════════════════════════════════════════════════════════

        # 4a. Momentum confirmation cut — only fires if trade is NOT profitable.
        #     If the trade is in profit (opt_premium > entry), skip entirely.
        #     A profitable trade does not need momentum validation — it is working.
        # 4a. Momentum confirmation cut — DISABLED (Handled by Server-Side OCO)
        # if (not pos.get("momentum_checked") and
        #         pos["fill_bar_count"] >= MOMENTUM_CONFIRM_BARS and
        #         opt_premium <= entry_prem):                        # ← KEY GUARD
        #     pos["momentum_checked"] = True
        #     atr_val       = inst.atr or pos.get("atr_at_entry", 5.0)
        #     required_move = MOMENTUM_CONFIRM_ATR_MULT * atr_val
        #     actual_move   = opt_premium - entry_prem
        #     if sig.direction == "PE":
        #         actual_move = entry_prem - opt_premium
        #     if actual_move < required_move:
        #         remaining = pos.get("remaining_lots", sig.final_lots)
        #         if remaining > 1:
        #             logger.info(
        #                 "EXIT L4: momentum_confirm fail %s move=%.2f < %.2f — cut 50%%",
        #                 trade_id, actual_move, required_move,
        #             )
        #             # await bus.publish(
        #             #     Topics.SESSION_EVENT,
        #             #     {"action": "partial_exit_50pct", "trade_id": trade_id,
        #             #      "reason": "momentum_confirm_fail"},
        #             #     source="risk_engine",
        #             # )
        #     else:
        #         logger.debug("Momentum OK: trade %s move=%.2f >= %.2f",
        #                      trade_id, actual_move, required_move)
        #     state.save_state()



def _advance_tsl(
    trade_id: str, pos: dict, sig, inst, opt_premium: float, broker_sync: bool
) -> None:
    """
    v12: Binary Snap — single atomic profit protection.

    Previous system: milestone ladder with 8-12 broker modify_order calls per trade.
    Caused: 400-error loops, rate limiting, SL rejections, complex phase tracking.

    New system: exactly ONE snap event per trade, exactly TWO broker calls total.

    Trigger: profit >= SNAP_TRIGGER_PCT (5%)
    Action:
      1. Aggressive LIMIT sell of SNAP_EXIT_FRACTION (60%) at ltp × SNAP_LIMIT_PCT (98%)
         → Fills immediately in normal conditions (98% of current bid).
         → Locks 60% of unrealised P&L atomically.
      2. modify_order on existing SL to entry × (1 + SNAP_BREAKEVEN_LOCK = 0.5%)
         → Remaining 40% protected at breakeven+.
         → Worst case on remaining 40% = tiny gain (entry+0.5%).

    The snap fires ONCE. pos["snap_fired"] = True prevents re-triggering.

    LTP source: option_chain[strike].ltp → best_ce/pe_ltp fallback → entry_prem.
    """
    if pos.get("snap_fired"):
        return   # snap already executed — do nothing

    entry_prem = pos.get("entry_premium", sig.entry_premium)
    if entry_prem <= 0:
        return

    # Best available LTP
    if opt_premium <= 0:
        direction = sig.direction if hasattr(sig, "direction") else sig.get("direction")
        instrument = sig.instrument if hasattr(sig, "instrument") else sig.get("instrument")
        from core.market_data import get_context
        ctx = get_context(instrument)
        fallback = (ctx.best_ce_ltp if direction == "CE" else ctx.best_pe_ltp)
        if fallback > 0:
            opt_premium = fallback
        else:
            return

    profit_pct = (opt_premium - entry_prem) / entry_prem

    # Track peak (used for logging only)
    if opt_premium > pos.get("peak_premium", 0):
        pos["peak_premium"] = opt_premium
        state.save_state()

    # Visibility: let operator see we're building profit before snap
    if 0.02 < profit_pct < SNAP_TRIGGER_PCT:
        logger.debug(
            "SNAP pending [%s]: profit=%.1f%% | snap fires at %.0f%% | "
            "current=₹%.2f hard_sl=₹%.2f",
            trade_id, profit_pct * 100, SNAP_TRIGGER_PCT * 100,
            opt_premium, pos.get("hard_sl", 0),
        )
        return

    if profit_pct < SNAP_TRIGGER_PCT:
        return

    # ── SNAP FIRES ────────────────────────────────────────────────────────────
    pos["snap_fired"] = True
    pos["phase"]      = 2     # signals TSL active to on_tick active_sl check
    state.save_state()

    remaining_lots = pos.get("remaining_lots", sig.final_lots)
    lots_to_exit   = max(1, round(remaining_lots * SNAP_EXIT_FRACTION))
    lots_remaining = remaining_lots - lots_to_exit

    tick         = 0.05
    snap_limit   = round(round(opt_premium * SNAP_LIMIT_PCT / tick) * tick, 2)
    breakeven_sl = round(round(entry_prem * (1 + SNAP_BREAKEVEN_LOCK) / tick) * tick, 2)

    logger.info(
        "SNAP FIRED [%s]: profit=%.1f%% | ltp=₹%.2f | "
        "exit %d lots @ ₹%.2f (%.0f%%) | SL snaps to ₹%.2f on %d lots",
        trade_id, profit_pct * 100, opt_premium,
        lots_to_exit, snap_limit, SNAP_EXIT_FRACTION * 100,
        breakeven_sl, lots_remaining,
    )

    pos["tsl_level"]          = breakeven_sl
    pos["remaining_lots"]     = lots_remaining
    pos["snap_exit_lots"]     = lots_to_exit
    pos["snap_exit_price"]    = snap_limit
    state.save_state()

    # FIX: 1-lot position — lots_remaining=0 after snap, nothing left to hold.
    # Route directly to _close_trade (full market exit) instead of _execute_snap
    # which would attempt to place a 0-qty SL → DH-905 rejection loop.
    if lots_remaining <= 0:
        logger.info(
            "SNAP FIRED on 1-lot position [%s]: no remainder — routing to full close @ market",
            trade_id,
        )
        if broker_sync:
            import asyncio
            loop = asyncio.get_event_loop()
            if loop.is_running():
                asyncio.ensure_future(_close_trade(trade_id, "snap_full_close_1lot"))
        return

    if broker_sync:
        import asyncio
        loop = asyncio.get_event_loop()
        if loop.is_running():
            asyncio.ensure_future(
                _execute_snap(trade_id, pos, sig, lots_to_exit, snap_limit, breakeven_sl)
            )


async def _execute_snap(
    trade_id: str, pos: dict, sig,
    lots_to_exit: int, snap_limit: float, breakeven_sl: float,
) -> None:
    """
    Executes the binary snap:
    1. Cancels native OCO if active to unlock margins
    2. Aggressive LIMIT sell of lots_to_exit at snap_limit
    3. Places standard STOP_LOSS on the remaining quantity at breakeven
    """
    from core.config import PAPER_TRADE, INSTRUMENTS, DHAN_CLIENT_ID, DHAN_API_TOKEN

    instrument_key = sig.instrument if hasattr(sig, "instrument") else sig.get("instrument")
    security_id    = sig.security_id if hasattr(sig, "security_id") else sig.get("security_id")
    lot_size       = INSTRUMENTS[instrument_key]["lot_size"]

    if PAPER_TRADE:
        logger.info("[PAPER] SNAP: LIMIT sell %d lots @ ₹%.2f | SL → ₹%.2f",
                    lots_to_exit, snap_limit, breakeven_sl)
        pos["tsl_broker_level"] = breakeven_sl
        state.save_state()
        return

    import asyncio
    from dhanhq import dhanhq as DhanHQ

    dhan = DhanHQ(DHAN_CLIENT_ID, DHAN_API_TOKEN)
    loop = asyncio.get_running_loop()

    # ── Call 1: Cancel active native OCO order if exists to release locked margin ──
    oco_id = pos.get("oco_order_id")
    if oco_id:
        logger.info("SNAP: Cancelling active native OCO order %s before partial exit...", oco_id)
        try:
            await loop.run_in_executor(
                None,
                lambda: dhan.cancel_forever(oco_id)
            )
            pos["oco_order_id"] = None
            state.save_state()
            # Brief delay to ensure exchange clears the margin lock
            await asyncio.sleep(0.5)
        except Exception as e:
            logger.error("SNAP: Failed to cancel OCO order %s: %s", oco_id, e)

    # ── Call 2: Aggressive LIMIT sell of 60% ─────────────────────────────────
    try:
        sell_resp = await loop.run_in_executor(
            None,
            lambda: dhan.place_order(
                security_id      = security_id,
                exchange_segment = INSTRUMENTS[instrument_key]["exchange"],
                transaction_type = "SELL",
                quantity         = lots_to_exit * lot_size,
                order_type       = "LIMIT",
                product_type     = "MARGIN",
                price            = snap_limit,
                trigger_price    = 0,
                validity         = "DAY",
            ),
        )
        sell_oid = (sell_resp or {}).get("data", {}).get("orderId")
        if sell_oid:
            logger.info("SNAP sell placed: %s | %d lots @ ₹%.2f",
                        sell_oid, lots_to_exit, snap_limit)
        else:
            logger.error("SNAP sell failed: %s", sell_resp)
    except Exception as e:
        logger.critical("SNAP sell exception: %s — position at risk", e)

    # ── Call 3: Place standard STOP_LOSS at breakeven for remainder ──────────
    # Guard: if no remainder exists, skip SL placement entirely (0-qty → DH-905)
    if pos.get("remaining_lots", 1) <= 0:
        logger.info("SNAP _execute_snap: remaining_lots=0 — skipping SL placement for %s", trade_id)
        state.save_state()
        return

    old_sl_oid = pos.get("sl_order_id")
    if old_sl_oid:
        try:
            tick = 0.05
            sl_limit   = round(round(breakeven_sl * 0.97 / tick) * tick, 2)
            mod_resp   = await loop.run_in_executor(
                None,
                lambda: dhan.modify_order(
                    old_sl_oid,
                    "STOP_LOSS",
                    None,
                    pos.get("remaining_lots", 1) * lot_size,
                    sl_limit,
                    breakeven_sl,
                    0,
                    "DAY"
                ),
            )
            if (mod_resp or {}).get("status") == "success":
                pos["tsl_broker_level"] = breakeven_sl
                logger.info("SNAP SL modified to ₹%.2f (breakeven+) via modify_order ✓",
                            breakeven_sl)
            else:
                logger.warning("SNAP modify_order rejected: %s — placing new SL", mod_resp)
                try:
                    dhan.cancel_order(old_sl_oid)
                except Exception:
                    pass
                sl_resp = await loop.run_in_executor(
                    None,
                    lambda: dhan.place_order(
                        security_id      = security_id,
                        exchange_segment = INSTRUMENTS[instrument_key]["exchange"],
                        transaction_type = "SELL",
                        quantity         = pos.get("remaining_lots", 1) * lot_size,
                        order_type       = "STOP_LOSS",
                        product_type     = "MARGIN",
                        price            = sl_limit,
                        trigger_price    = breakeven_sl,
                        validity         = "DAY",
                    ),
                )
                new_sl_oid = (sl_resp or {}).get("data", {}).get("orderId")
                if new_sl_oid:
                    pos["sl_order_id"] = new_sl_oid
                    pos["tsl_broker_level"] = breakeven_sl
        except Exception as e:
            logger.critical("SNAP SL modify failed: %s — software TSL at ₹%.2f", e, breakeven_sl)
    else:
        # Place new standard STOP_LOSS (since native OCO was cancelled above)
        try:
            tick = 0.05
            sl_limit = round(round(breakeven_sl * 0.97 / tick) * tick, 2)
            sl_resp = await loop.run_in_executor(
                None,
                lambda: dhan.place_order(
                    security_id      = security_id,
                    exchange_segment = INSTRUMENTS[instrument_key]["exchange"],
                    transaction_type = "SELL",
                    quantity         = pos.get("remaining_lots", 1) * lot_size,
                    order_type       = "STOP_LOSS",
                    product_type     = "MARGIN",
                    price            = sl_limit,
                    trigger_price    = breakeven_sl,
                    validity         = "DAY",
                ),
            )
            new_sl_oid = (sl_resp or {}).get("data", {}).get("orderId")
            if new_sl_oid:
                pos["sl_order_id"] = new_sl_oid
                pos["tsl_broker_level"] = breakeven_sl
                logger.info("SNAP SL deployed at breakeven+ | orderId=%s | ₹%.2f", new_sl_oid, breakeven_sl)
            else:
                logger.critical("SNAP: Failed to place standard SL order! Response: %s", sl_resp)
        except Exception as e:
            logger.critical("SNAP: SL placement exception: %s — software TSL active at ₹%.2f", e, breakeven_sl)
    state.save_state()

async def _update_broker_sl_and_mark(
    trade_id: str, pos: dict, sig, new_tsl: float, zone: int
) -> None:
    await _update_broker_sl(trade_id, pos, sig, new_tsl)
    pos["tsl_broker_step"]  = zone
    pos["tsl_broker_level"] = new_tsl
    state.save_state()


async def on_tick(event: Event) -> None:
    if not state.open_positions:
        return
    symbol = event.payload.get("symbol")
    for trade_id, pos in list(state.open_positions.items()):
        sig_data = pos["signal"]
        sig_inst = sig_data.instrument if hasattr(sig_data, "instrument") else sig_data.get("instrument")
        if sig_inst != symbol:
            continue
        if pos.get("closing", False):
            continue
        if pos.get("status") == "partial_exit_pending":
            continue

        inst = state.get(symbol)
        sig  = Signal.from_dict(sig_data) if isinstance(sig_data, dict) else sig_data
        opt_premium = _get_option_premium(sig, inst)

        # FIX: If strike returns 0 (key miss or unsubscribed), fall back to
        # best_ce_ltp / best_pe_ltp from the 3-min REST chain before skipping.
        # Root cause of 15-May BANKNIFTY 54200 CE: _get_option_premium returned 0
        # → on_tick skipped the trade for all 20 bars → snap never fired,
        # T1 never hit, SL never modified despite CE hitting ₹911 (+18.2%).
        if opt_premium <= 0:
            direction = sig.direction if hasattr(sig, "direction") else sig.get("direction")
            from core.market_data import get_context as _gc
            _ctx = _gc(symbol)
            opt_premium = (_ctx.best_ce_ltp if direction == "CE" else _ctx.best_pe_ltp) or 0
            if opt_premium <= 0:
                continue   # genuinely no price data — skip
            logger.debug("on_tick: using best_ltp=₹%.2f fallback for %s (strike key miss)",
                         opt_premium, trade_id)

        # ── Advance TSL on tick (locks profits at breakeven and exits 60% of position) ──
        if TSL_TICK_ADVANCE and opt_premium > pos.get("entry_premium", 0):
            _advance_tsl(trade_id, pos, sig, inst, opt_premium, broker_sync=True)

        # ── Software Stop Loss check for post-snap trailing phase (safety fallback) ──
        phase = pos.get("phase", 0)
        if phase >= 2:
            active_sl = pos.get("tsl_level")
            if active_sl and opt_premium <= active_sl:
                reason = f"tick_tsl_ladder_p{phase}"
                logger.warning("EXIT L1 TICK: %s opt=₹%.2f ≤ active_sl=₹%.2f (%s)",
                               trade_id, opt_premium, active_sl, reason)
                await _close_trade(trade_id, reason)


async def on_vix_update(event: Event) -> None:
    global _prev_vix, _vix_change_rate, _vix_circuit_armed, _vix_cooldown_until

    new_vix = event.payload.get("vix", state.vix)
    if _prev_vix > 0:
        _vix_change_rate = new_vix - _prev_vix
    _prev_vix = new_vix

    if abs(_vix_change_rate) >= VIX_VELOCITY_OVERRIDE:
        from core.config import REGIME_VIX_LOW_MAX, REGIME_VIX_TRENDING_MAX
        if new_vix <= REGIME_VIX_LOW_MAX:
            new_regime = "LOW"
        elif new_vix <= REGIME_VIX_TRENDING_MAX:
            new_regime = "TRENDING"
        else:
            new_regime = "SPIKE"
        if new_regime != state.regime:
            logger.warning("VIX velocity %.2f/tick → regime override: %s → %s",
                           _vix_change_rate, state.regime, new_regime)
            state.update_regime(new_regime)

    if new_vix >= VIX_CIRCUIT_LEVEL and not _vix_circuit_armed:
        _vix_circuit_armed = True
        _vix_cooldown_until = datetime.now().replace(
            minute=datetime.now().minute + VIX_COOLDOWN_MINUTES,
            second=0, microsecond=0,
        )
        logger.critical("VIX CIRCUIT: VIX=%.2f ≥ %.0f — closing all, cooldown until %s",
                        new_vix, VIX_CIRCUIT_LEVEL, _vix_cooldown_until.strftime("%H:%M"))
        for trade_id in list(state.open_positions.keys()):
            await _close_trade(trade_id, "vix_circuit_breaker")
        await bus.publish(Topics.SESSION_EVENT,
                          {"action": "vix_circuit_breaker", "vix": new_vix},
                          source="risk_engine")

    if _vix_circuit_armed and _vix_cooldown_until:
        if datetime.now() >= _vix_cooldown_until:
            _vix_circuit_armed = False
            _vix_cooldown_until = None
            logger.info("VIX circuit reset — trading resumed")


def _is_aligned_with_market(signal: Signal) -> bool:
    """
    v10: Cross-index alignment gate.
    Reads confirmed_trend (2-BOS confirmed) not .trend or smc_trend property.
    Prevents a single Bullish CHoCH on one instrument from blocking PE on the other.
    """
    other_sym  = "BANKNIFTY" if signal.instrument == "NIFTY" else "NIFTY"
    other_inst = state.get(other_sym)
    # Use confirmed_trend — requires 2 BOS to flip, not a single CHoCH
    other_trend = other_inst.smc_15m.confirmed_trend or other_inst.smc_15m.trend
    if signal.direction == "CE" and other_trend == "BEARISH":
        return False
    if signal.direction == "PE" and other_trend == "BULLISH":
        return False
    return True


def _get_option_premium(sig, inst) -> float:
    strike    = float(sig.strike if hasattr(sig, "strike") else sig.get("strike"))
    direction = sig.direction if hasattr(sig, "direction") else sig.get("direction")
    opt = inst.option_chain.get(strike)
    if opt is None:
        return 0.0
    return opt.ce_ltp if direction == "CE" else opt.pe_ltp


async def _update_broker_sl(trade_id: str, pos: dict, sig, new_tsl: float) -> None:
    """
    v9: TSL broker order placement.
    Zone 1 (phase 0): uses STOP_LOSS (initial hard SL at entry).
    Zone 2+ (phase >= 2): uses LIMIT order — no margin block required on Dhan.
    This eliminates the rejection loop seen on 11-May where STOP_LOSS updates
    were rejected 5+ times per trade while NakedSL monitor kept retrying.

    After placement, polls for 2 seconds to confirm PENDING status.
    If not confirmed, logs CRITICAL and leaves software TSL active.
    """
    from core.config import PAPER_TRADE, INSTRUMENTS, DHAN_CLIENT_ID, DHAN_API_TOKEN, SL_LIMIT_PCT

    remaining_lots = pos.get("remaining_lots", sig.final_lots)
    instrument_key = sig.instrument if hasattr(sig, "instrument") else sig.get("instrument")
    lot_size = sig.lot_size if hasattr(sig, "lot_size") else                INSTRUMENTS[instrument_key]["lot_size"]

    if pos.get("status") == "partial_exit_pending":
        return

    if PAPER_TRADE:
        pos["sl_order_id"] = f"PAPER_TSL_{trade_id}_z{pos.get('phase', 0)}"
        return

    # FIX: Use modify_order FIRST (atomic — no SL gap window)
    # Only fall back to cancel + place_new if modify is rejected/unavailable.
    # This eliminates the ~200ms window where no SL exists during a fast crash.
    old_oid = pos.get("sl_order_id")
    if old_oid:
        try:
            from dhanhq import dhanhq as DhanHQ
            import asyncio
            dhan_c = DhanHQ(DHAN_CLIENT_ID, DHAN_API_TOKEN)
            loop_c = asyncio.get_running_loop()

            # Check current status first
            status_resp = await loop_c.run_in_executor(
                None, lambda: dhan_c.get_order_by_id(old_oid)
            )
            data_list = (status_resp or {}).get("data", [])
            old_status = ""
            if data_list and isinstance(data_list, list):
                old_status = str(data_list[0].get("orderStatus", "")).upper()

            if old_status == "TRADED":
                logger.info("TSL: old SL %s already TRADED — position closed at broker", old_oid)
                state.remove_position(trade_id)
                return

            if old_status in ("PENDING", "TRIGGER_PENDING", "OPEN", "TRANSIT", ""):
                # Attempt atomic modify (no gap window)
                tick = 0.05
                sl_trigger = round(round(new_tsl / tick) * tick, 2)
                sl_limit   = round(round((new_tsl * SL_LIMIT_PCT) / tick) * tick, 2)
                try:
                    mod_resp = await loop_c.run_in_executor(
                        None,
                        lambda: dhan_c.modify_order(
                            old_oid,
                            "STOP_LOSS",
                            None,
                            pos.get("remaining_lots", sig.final_lots) * (
                                sig.lot_size if hasattr(sig, "lot_size")
                                else INSTRUMENTS[instrument_key]["lot_size"]
                            ),
                            sl_limit,
                            sl_trigger,
                            0,
                            "DAY"
                        )
                    )
                    mod_status = (mod_resp or {}).get("status", "")
                    if mod_status == "success":
                        pos["sl_order_id"]    = old_oid   # same order ID, just modified
                        pos["tsl_broker_level"] = new_tsl
                        logger.info("TSL modify_order ✓ | oid=%s ₹%.2f→₹%.2f trigger=₹%.2f",
                                    old_oid, pos.get("tsl_broker_level", 0), new_tsl, sl_trigger)
                        return  # ← atomic modify succeeded, no cancel+replace needed
                    else:
                        logger.warning("TSL modify_order rejected (status=%s) — falling back to cancel+replace",
                                       mod_status)
                except Exception as me:
                    logger.warning("TSL modify_order exception: %s — falling back to cancel+replace", me)

            # Fallback: cancel + place new order
            try:
                dhan_c.cancel_order(old_oid)
                pos["sl_order_id"] = None
            except Exception as exc:
                logger.error("TSL: cancel old SL %s failed: %s", old_oid, exc)

        except Exception as exc:
            logger.error("TSL: status check %s failed: %s", old_oid, exc)

    # Determine order type based on TSL zone
    # Zone 1 (phase 0-1): STOP_LOSS — standard hard SL
    # Zone 2+ (phase >= 2): LIMIT — no margin block, avoids Dhan rejection
    phase        = pos.get("phase", 0)
    use_limit    = TSL_USE_LIMIT_FROM_ZONE2 and phase >= 2
    security_id  = sig.security_id if hasattr(sig, "security_id") else sig.get("security_id")

    try:
        from dhanhq import dhanhq as DhanHQ
        import asyncio
        dhan = DhanHQ(DHAN_CLIENT_ID, DHAN_API_TOKEN)
        loop = asyncio.get_running_loop()
        tick = 0.05

        if use_limit:
            # LIMIT order: places at TSL level on the limit book
            # Fills naturally if price falls to this level, no margin block required
            limit_price = round(round(new_tsl / tick) * tick, 2)
            resp = await loop.run_in_executor(
                None,
                lambda: dhan.place_order(
                    security_id      = security_id,
                    exchange_segment = INSTRUMENTS[instrument_key]["exchange"],
                    transaction_type = "SELL",
                    quantity         = remaining_lots * lot_size,
                    order_type       = "LIMIT",
                    product_type     = "MARGIN",
                    price            = limit_price,
                    trigger_price    = 0,
                    validity         = "DAY",
                ),
            )
            order_desc = f"LIMIT @ ₹{limit_price:.2f}"
        else:
            # STOP_LOSS order: standard initial SL
            sl_trigger = round(round(new_tsl / tick) * tick, 2)
            sl_limit   = round(round((new_tsl * SL_LIMIT_PCT) / tick) * tick, 2)
            resp = await loop.run_in_executor(
                None,
                lambda: dhan.place_order(
                    security_id      = security_id,
                    exchange_segment = INSTRUMENTS[instrument_key]["exchange"],
                    transaction_type = "SELL",
                    quantity         = remaining_lots * lot_size,
                    order_type       = "STOP_LOSS",
                    product_type     = "MARGIN",
                    price            = sl_limit,
                    trigger_price    = sl_trigger,
                    validity         = "DAY",
                ),
            )
            order_desc = f"STOP_LOSS trigger=₹{sl_trigger:.2f} limit=₹{sl_limit:.2f}"

        new_oid = (resp or {}).get("data", {}).get("orderId")
        if not new_oid:
            logger.error("TSL: no orderId for %s zone%d: %s", trade_id, phase, resp)
            return

        pos["sl_order_id"] = new_oid
        logger.info("TSL %s | ₹%.2f | %s | trade=%s lots=%d",
                    "LIMIT" if use_limit else "SL", new_tsl, order_desc, trade_id, remaining_lots)

        # Verification loop: confirm order active within 2s
        # If REJECTED: retry with MARKET EXIT if price within 0.1% of floor
        await asyncio.sleep(1.0)
        try:
            conf_resp = await loop.run_in_executor(
                None, lambda: dhan.get_order_by_id(new_oid)
            )
            conf_data   = (conf_resp or {}).get("data", [])
            conf_status = ""
            if conf_data and isinstance(conf_data, list):
                conf_status = str(conf_data[0].get("orderStatus", "")).upper()

            if conf_status in ("PENDING", "TRIGGER_PENDING", "OPEN", "TRANSIT"):
                pos["tsl_broker_level"] = new_tsl
                logger.info("TSL confirmed ACTIVE: %s status=%s ₹%.2f",
                            new_oid, conf_status, new_tsl)

            elif conf_status in ("REJECTED", "CANCELLED", ""):
                logger.critical(
                    "TSL REJECTED post-confirm: %s status=%s trade=%s ₹%.2f — checking price",
                    new_oid, conf_status, trade_id, new_tsl,
                )
                pos["sl_order_id"] = None

                # If current price is within TSL_MODIFY_RETRY_BAND of the floor,
                # fire MARKET EXIT immediately — do not leave position naked
                sig_instrument = sig.instrument if hasattr(sig, "instrument") else sig.get("instrument")
                inst_chk = state.get(sig_instrument)
                direction_chk = sig.direction if hasattr(sig, "direction") else sig.get("direction")
                from risk.risk_engine import _get_option_premium
                current_price = _get_option_premium(sig, inst_chk)
                if current_price > 0 and abs(current_price - new_tsl) / new_tsl <= TSL_MODIFY_RETRY_BAND:
                    logger.critical(
                        "TSL MARKET EXIT: price ₹%.2f within %.1f%% of floor ₹%.2f — closing %s",
                        current_price, TSL_MODIFY_RETRY_BAND * 100, new_tsl, trade_id
                    )
                    import asyncio as _asyncio
                    _asyncio.ensure_future(
                        _close_trade(trade_id, "tsl_rejected_market_exit")
                    )
                else:
                    logger.critical("TSL REJECTED — software floor active at ₹%.2f", new_tsl)
        except Exception as ce:
            logger.debug("TSL confirm poll failed: %s", ce)

    except Exception as exc:
        logger.critical("TSL CRITICAL: broker order FAILED for %s at ₹%.2f: %s — software TSL active",
                        trade_id, new_tsl, exc)


async def _close_trade(trade_id: str, reason: str) -> None:
    pos = state.open_positions.get(trade_id)
    if not pos or pos.get("closing", False):
        return
    pos["closing"] = True
    sig = pos["signal"]
    direction  = sig.direction if hasattr(sig, "direction") else sig.get("direction")
    instrument = sig.instrument if hasattr(sig, "instrument") else sig.get("instrument")

    global _portfolio_delta
    if _direction_exposure.get(direction, 0) > 0:
        _direction_exposure[direction] -= 1
    from core.market_data import get_context as _gctx2
    _close_ctx = _gctx2(instrument)
    _close_delta = (_close_ctx.best_ce_delta if direction == "CE"
                    else -_close_ctx.best_pe_delta)
    _portfolio_delta = round(_portfolio_delta - _close_delta, 4)

    logger.info("Closing trade %s | reason=%s | delta=%.3f", trade_id, reason, _portfolio_delta)
    await bus.publish(
        Topics.SESSION_EVENT,
        {"action": "close_position", "trade_id": trade_id, "reason": reason},
        source="risk_engine",
    )
    await bus.publish(
        Topics.SESSION_EVENT,
        {"action": "trade_exited", "trade_id": trade_id,
         "symbol": instrument, "direction": direction, "reason": reason},
        source="risk_engine",
    )


def _vix_lot_cap(vix: float) -> int:
    for cfg in VIX_LOT_CAPS.values():
        if vix <= cfg["max_vix"]:
            return cfg["max_lots"]
    return 1


# ── VIX circuit state ──────────────────────────────────────────────────────────
_vix_circuit_armed: bool = False
_vix_cooldown_until: Optional[datetime] = None
_prev_vix: float = 0.0
_vix_change_rate: float = 0.0

VIX_CIRCUIT_LEVEL: float     = 25.0
VIX_COOLDOWN_MINUTES: int    = 30
VIX_VELOCITY_OVERRIDE: float = 2.0


def register() -> None:
    _recalculate_exposure()
    bus.subscribe(Topics.SIGNAL,       on_signal)
    bus.subscribe(Topics.ORDER_FILL,   on_fill)
    bus.subscribe(Topics.BAR_1M_CLOSE, on_bar_close)
    bus.subscribe(Topics.TICK,         on_tick)
    bus.subscribe(Topics.VIX_UPDATE,   on_vix_update)
    logger.info("RiskEngine v15 registered")
