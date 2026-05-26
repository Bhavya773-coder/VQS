"""
token_manager.py — Daily access token validation for Dhan retail API.

HOW DHAN TOKENS WORK (retail accounts):
  Dhan's TOTP is two-factor authentication for logging into the portal/app.
  It does NOT enable programmatic token generation via API — that feature
  is only available to Dhan Partner/institutional accounts.

  For retail accounts, the access token is generated manually:
    1. Open Dhan app or dhan.co
    2. Log in (enter TOTP from Google Authenticator when prompted)
    3. Go to: My Profile → Developer → Access Token
    4. Copy the token shown (it changes at midnight IST each day)
    5. Paste it into .env as DHAN_API_TOKEN=eyJ...
    6. Start main.py — the engine uses the token directly

  The token is a signed JWT valid until midnight IST on the same day.
  Run update_token.py each morning before starting the engine.

This module:
  - Validates the token is present and not expired at startup
  - Logs expiry time so you know exactly when to refresh
  - Aborts startup cleanly if no token is set
"""
from __future__ import annotations
import logging
import os
from datetime import datetime
from typing import Optional

logger = logging.getLogger(__name__)


def generate_and_refresh_token() -> Optional[str]:
    """
    For retail Dhan accounts this is a no-op — tokens are set manually.
    Returns None always, signalling main.py to use DHAN_API_TOKEN from .env.
    """
    totp_secret = os.getenv("DHAN_TOTP_SECRET", "").strip()
    if totp_secret:
        logger.info(
            "DHAN_TOTP_SECRET is set but programmatic token generation is not "
            "available for retail Dhan accounts. "
            "Please copy today's token from: Dhan App → My Profile → Developer → Access Token"
        )
    return None


def validate_token_age() -> None:
    """
    Validate the token in DHAN_API_TOKEN:
      - Empty → log critical error and explain where to get the token
      - Expired JWT → log error with exact expiry time
      - Valid → log expiry time so you know when to refresh
    """
    token = os.getenv("DHAN_API_TOKEN", "").strip()

    if not token:
        logger.critical(
            "DHAN_API_TOKEN is not set in .env  ←  ENGINE WILL FAIL\n"
            "  Get today's token:\n"
            "    1. Open Dhan app or dhan.co\n"
            "    2. Log in (use TOTP from Google Authenticator if prompted)\n"
            "    3. My Profile → Developer → Access Token\n"
            "    4. Copy the token\n"
            "    5. Edit .env → set DHAN_API_TOKEN=<paste token here>\n"
            "    6. Restart main.py"
        )
        return

    # Try to decode expiry from JWT without verification
    exp_dt = _decode_jwt_expiry(token)
    now    = datetime.now()

    if exp_dt:
        if exp_dt < now:
            logger.critical(
                "DHAN_API_TOKEN EXPIRED at %s  ←  ENGINE WILL FAIL\n"
                "  Get a fresh token:\n"
                "    Dhan App → My Profile → Developer → Access Token\n"
                "    Then update DHAN_API_TOKEN in .env and restart.",
                exp_dt.strftime("%Y-%m-%d %H:%M IST"),
            )
        else:
            mins_left = int((exp_dt - now).total_seconds() / 60)
            logger.info(
                "Token valid — expires at %s (%d min remaining)",
                exp_dt.strftime("%H:%M IST"), mins_left,
            )
    else:
        # Non-JWT or undecodable — just confirm it is present
        logger.info("Token present (length=%d)", len(token))


def _decode_jwt_expiry(token: str) -> Optional[datetime]:
    """Decode the exp claim from a JWT without signature verification."""
    try:
        import base64, json
        parts = token.split(".")
        if len(parts) != 3:
            return None
        # Add padding
        padded = parts[1] + "=" * (4 - len(parts[1]) % 4)
        payload = json.loads(base64.b64decode(padded))
        exp = payload.get("exp")
        if exp:
            return datetime.fromtimestamp(int(exp))
    except Exception:
        pass
    return None


def check_token_or_abort() -> bool:
    """
    Returns True if token is present and not expired.
    Returns False if missing or expired — caller should abort.
    """
    token = os.getenv("DHAN_API_TOKEN", "").strip()
    if not token:
        return False
    exp_dt = _decode_jwt_expiry(token)
    if exp_dt and exp_dt < datetime.now():
        return False
    return True
