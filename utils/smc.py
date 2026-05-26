"""
smc.py — Smart Money Concepts utility.
Tracks market structure: HH, HL, LH, LL, BOS, and CHoCH.

v10: 2-BOS CHoCH confirmation model (fixes structural CE bias).

Problem observed across May 6-12 live sessions:
  A single Bullish CHoCH immediately flipped smc_15m.trend = BULLISH,
  blocking all PE signals for the rest of the session even when the market
  continued making lower lows. On 12-May, 5 consecutive Bearish BOS
  were followed by one Bullish CHoCH at 13:02 — trend locked BULLISH,
  no PE was possible for the 2.5 hours remaining in the session while
  Nifty fell a further 150 points.

Fix — Two-phase CHoCH model:
  Phase 1 (CHoCH fires):
    - Set pending_choch_direction = new direction
    - Reset pending_choch_bos_count = 0
    - DO NOT flip .trend yet (keep old confirmed trend)
    - Set confirmed_trend = old trend (unchanged)
    - Log at WARNING as before (for visibility)

  Phase 2 (BOS confirms CHoCH):
    - For each BOS in the same direction as pending_choch_direction:
      pending_choch_bos_count += 1
    - Once pending_choch_bos_count >= CHoCH_CONFIRM_BOS (default 2):
      confirmed_trend = pending_choch_direction  ← NOW signal_funnel sees it
      .trend = pending_choch_direction            ← internal structural record
      pending_choch_direction = ""               ← confirmation consumed
      Log at WARNING "CHoCH CONFIRMED after N BOS"

  Result:
    - signal_funnel reads confirmed_trend (2-BOS confirmed)
    - .trend still flips immediately for structural bookkeeping
    - PE is no longer blocked by a single bounce candle

CHoCH_CONFIRM_BOS = 2
  Evidence: on 12-May, the 13:02 Bullish CHoCH was followed by ONE
  Bearish BOS at 14:22 before the market resumed hard selling.
  With 2-BOS confirmation required, the Bullish CHoCH at 13:02 would
  have needed a second Bullish BOS to confirm BULLISH trend — that
  BOS never came, so confirmed_trend would have stayed BEARISH.
  All PE signals from 13:00-15:20 would have been available.
"""
from __future__ import annotations
import logging
from typing import List
from core.market_state import OHLCBar, MarketStructure
from utils.indicators import pivot_high, pivot_low

logger = logging.getLogger(__name__)

# Number of BOS required to confirm a CHoCH direction change
# 1 = current behaviour (instant flip on CHoCH — causes CE bias)
# 2 = recommended (single bounce cannot override established trend)
# 3 = conservative (use on high-volatility/expiry sessions)
CHoCH_CONFIRM_BOS: int = 2


def update_structure(
    bars: List[OHLCBar],
    current_struct: MarketStructure,
    timeframe: str = "1m",
) -> MarketStructure:
    """
    Detects HH, HL, LH, LL and identifies BOS/CHoCH.
    Uses 3-bar pivots for structure identification.

    3+1 GUARD RULE:
      Candle N:   High/Low crosses the structural level (pending_break set)
      Candle N+1: Close MUST confirm above/below that level to trigger BOS/CHoCH.

    v10 change: CHoCH no longer immediately flips confirmed_trend.
    signal_funnel reads confirmed_trend (2-BOS confirmed),
    not .trend (which still updates immediately for internal bookkeeping).
    """
    if len(bars) < 15:
        return current_struct

    lookback  = 3
    high_pivot = pivot_high(bars, lookback)
    low_pivot  = pivot_low(bars, lookback)

    curr_bar = bars[-1]
    price    = curr_bar.close
    high     = curr_bar.high
    low      = curr_bar.low

    new_struct = MarketStructure(
        trend                       = current_struct.trend,
        last_hh                     = current_struct.last_hh,
        last_hl                     = current_struct.last_hl,
        last_lh                     = current_struct.last_lh,
        last_ll                     = current_struct.last_ll,
        last_bos_price              = current_struct.last_bos_price,
        last_choch_price            = current_struct.last_choch_price,
        pending_break               = current_struct.pending_break,
        change_of_character         = False,       # reset each bar
        bos_count_since_choch       = current_struct.bos_count_since_choch,
        change_of_character_direction = current_struct.change_of_character_direction,
        # v10 fields
        pending_choch_direction     = current_struct.pending_choch_direction,
        pending_choch_bos_count     = current_struct.pending_choch_bos_count,
        confirmed_trend             = current_struct.confirmed_trend,
    )

    # ── 1. Map Pivots → HH / HL / LH / LL ────────────────────────────────────
    if high_pivot:
        if new_struct.last_hh is None or high_pivot > new_struct.last_hh:
            new_struct.last_hh = high_pivot
        elif high_pivot < new_struct.last_hh:
            new_struct.last_lh = high_pivot

    if low_pivot:
        if new_struct.last_ll is None or low_pivot < new_struct.last_ll:
            new_struct.last_ll = low_pivot
        elif low_pivot > new_struct.last_ll:
            new_struct.last_hl = low_pivot

    # ── 2. Check for pending BOS wick (Candle N behaviour) ───────────────────
    if new_struct.trend == "BULLISH" and new_struct.last_hh:
        if high > new_struct.last_hh and price <= new_struct.last_hh:
            new_struct.pending_break = (new_struct.last_hh, "BOS_BULLISH")

    elif new_struct.trend == "BEARISH" and new_struct.last_ll:
        if low < new_struct.last_ll and price >= new_struct.last_ll:
            new_struct.pending_break = (new_struct.last_ll, "BOS_BEARISH")

    # ── 3. Confirm pending break (Candle N+1 behaviour) ──────────────────────
    if new_struct.pending_break:
        level, btype = new_struct.pending_break

        if btype == "BOS_BULLISH" and price > level:
            # ── Bullish BOS confirmed ──────────────────────────────────────
            logger.info("SMC [%s]: 3+1 Confirm! Bullish BOS @ %.2f", timeframe, price)
            new_struct.last_bos_price = price
            new_struct.last_hh        = price
            new_struct.pending_break  = None

            # Does this BOS confirm a pending Bullish CHoCH?
            if new_struct.pending_choch_direction == "BULLISH":
                new_struct.pending_choch_bos_count += 1
                logger.info(
                    "SMC [%s]: Bullish BOS confirming pending CHoCH (%d/%d)",
                    timeframe, new_struct.pending_choch_bos_count, CHoCH_CONFIRM_BOS,
                )
                if new_struct.pending_choch_bos_count >= CHoCH_CONFIRM_BOS:
                    _confirm_choch(new_struct, "BULLISH", price, timeframe)

        elif btype == "BOS_BEARISH" and price < level:
            # ── Bearish BOS confirmed ──────────────────────────────────────
            logger.info("SMC [%s]: 3+1 Confirm! Bearish BOS @ %.2f", timeframe, price)
            new_struct.last_bos_price = price
            new_struct.last_ll        = price
            new_struct.pending_break  = None

            # Does this BOS confirm a pending Bearish CHoCH?
            if new_struct.pending_choch_direction == "BEARISH":
                new_struct.pending_choch_bos_count += 1
                logger.info(
                    "SMC [%s]: Bearish BOS confirming pending CHoCH (%d/%d)",
                    timeframe, new_struct.pending_choch_bos_count, CHoCH_CONFIRM_BOS,
                )
                if new_struct.pending_choch_bos_count >= CHoCH_CONFIRM_BOS:
                    _confirm_choch(new_struct, "BEARISH", price, timeframe)

        elif btype == "CH_BEARISH" and price < level:
            # ── Bearish CHoCH detected — Phase 1: pending, not confirmed ──
            logger.warning("SMC [%s]: 3+1 Confirm! Bearish CHoCH @ %.2f"
                           " (pending confirmation — need %d BOS)",
                           timeframe, price, CHoCH_CONFIRM_BOS)
            new_struct.trend                       = "BEARISH"  # structural bookkeeping
            new_struct.change_of_character         = True
            new_struct.last_choch_price            = price
            new_struct.change_of_character_direction = "BEARISH"
            new_struct.pending_break               = None
            # v10: arm pending confirmation — confirmed_trend stays BULLISH until 2 BOS
            if new_struct.confirmed_trend != "BEARISH":
                new_struct.pending_choch_direction  = "BEARISH"
                new_struct.pending_choch_bos_count  = 0
                # confirmed_trend intentionally NOT changed here

        elif btype == "CH_BULLISH" and price > level:
            # ── Bullish CHoCH detected — Phase 1: pending, not confirmed ──
            logger.warning("SMC [%s]: 3+1 Confirm! Bullish CHoCH @ %.2f"
                           " (pending confirmation — need %d BOS)",
                           timeframe, price, CHoCH_CONFIRM_BOS)
            new_struct.trend                       = "BULLISH"  # structural bookkeeping
            new_struct.change_of_character         = True
            new_struct.last_choch_price            = price
            new_struct.change_of_character_direction = "BULLISH"
            new_struct.pending_break               = None
            # v10: arm pending confirmation — confirmed_trend stays BEARISH until 2 BOS
            if new_struct.confirmed_trend != "BULLISH":
                new_struct.pending_choch_direction  = "BULLISH"
                new_struct.pending_choch_bos_count  = 0
                # confirmed_trend intentionally NOT changed here

    # ── 4. Detect fresh CHoCH (initial pending setup) ─────────────────────────
    if new_struct.trend == "BULLISH" and new_struct.last_hl and price < new_struct.last_hl:
        new_struct.pending_break = (new_struct.last_hl, "CH_BEARISH")

    elif new_struct.trend == "BEARISH" and new_struct.last_lh and price > new_struct.last_lh:
        new_struct.pending_break = (new_struct.last_lh, "CH_BULLISH")

    elif new_struct.trend == "NEUTRAL":
        if new_struct.last_hh and new_struct.last_hl:
            new_struct.trend = "BULLISH"
            new_struct.confirmed_trend = "BULLISH"   # first trend from NEUTRAL confirms immediately
        elif new_struct.last_ll and new_struct.last_lh:
            new_struct.trend = "BEARISH"
            new_struct.confirmed_trend = "BEARISH"

    # ── 5. Cancel pending CHoCH if a BOS fires in the OPPOSITE direction ──────
    # Example: Bullish CHoCH pending (need 2 bullish BOS), but a Bearish BOS fires first.
    # This means the reversal failed — cancel the pending CHoCH.
    if new_struct.pending_choch_direction == "BULLISH":
        if new_struct.last_bos_price and new_struct.last_bos_price < (new_struct.last_choch_price or 0):
            logger.info("SMC [%s]: Pending Bullish CHoCH CANCELLED — bearish BOS fired first",
                        timeframe)
            new_struct.pending_choch_direction = ""
            new_struct.pending_choch_bos_count = 0

    elif new_struct.pending_choch_direction == "BEARISH":
        if new_struct.last_bos_price and new_struct.last_bos_price > (new_struct.last_choch_price or 0):
            logger.info("SMC [%s]: Pending Bearish CHoCH CANCELLED — bullish BOS fired first",
                        timeframe)
            new_struct.pending_choch_direction = ""
            new_struct.pending_choch_bos_count = 0

    return new_struct


def _confirm_choch(struct: MarketStructure, direction: str, price: float, timeframe: str) -> None:
    """
    Finalise a CHoCH that has now received CHoCH_CONFIRM_BOS confirmations.
    This is the moment signal_funnel can see the new trend direction.
    """
    struct.confirmed_trend          = direction
    struct.pending_choch_direction  = ""
    struct.pending_choch_bos_count  = 0
    logger.warning(
        "SMC [%s]: CHoCH CONFIRMED %s @ %.2f after %d BOS — "
        "confirmed_trend now %s (was %s)",
        timeframe, direction, price, CHoCH_CONFIRM_BOS,
        direction, "BULLISH" if direction == "BEARISH" else "BEARISH",
    )
