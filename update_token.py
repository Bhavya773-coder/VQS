#!/usr/bin/env python3
"""
update_token.py — Morning token updater for Dhan retail API.

Run this ONCE each morning before starting main.py:

    python update_token.py

It will:
  1. Ask you to paste today's Dhan access token
  2. Validate it is a proper JWT and not expired
  3. Write it to .env automatically
  4. Confirm you are ready to start main.py

Where to get today's token:
  Dhan App (mobile) → My Profile → Developer → Access Token
  OR
  dhan.co → Login → My Profile → Developer → Access Token

The token resets at midnight IST each day.
"""
import os, sys, base64, json
from datetime import datetime
from pathlib import Path

ENV_FILE = Path(".env")


def decode_expiry(token: str):
    try:
        parts = token.split(".")
        if len(parts) != 3:
            return None
        padded = parts[1] + "=" * (4 - len(parts[1]) % 4)
        payload = json.loads(base64.b64decode(padded))
        exp = payload.get("exp")
        return datetime.fromtimestamp(int(exp)) if exp else None
    except Exception:
        return None


def update_env(token: str) -> None:
    """Write DHAN_API_TOKEN into .env, preserving all other lines."""
    if not ENV_FILE.exists():
        print(f"  Creating {ENV_FILE}")
        ENV_FILE.write_text(f"DHAN_API_TOKEN={token}\n")
        return

    lines = ENV_FILE.read_text().splitlines()
    new_lines = []
    replaced = False
    for line in lines:
        if line.startswith("DHAN_API_TOKEN="):
            new_lines.append(f"DHAN_API_TOKEN={token}")
            replaced = True
        else:
            new_lines.append(line)
    if not replaced:
        new_lines.append(f"DHAN_API_TOKEN={token}")

    ENV_FILE.write_text("\n".join(new_lines) + "\n")


def main():
    print()
    print("═" * 55)
    print("  DHAN SCALPING ENGINE — MORNING TOKEN SETUP")
    print("═" * 55)
    print()
    print("  Where to find today's token:")
    print("  1. Open Dhan app on your phone")
    print("  2. My Profile → Developer → Access Token")
    print("  3. Tap to copy the token")
    print()

    token = input("  Paste your Dhan access token here: ").strip()

    if not token:
        print("\n  ✗  No token entered. Exiting.")
        sys.exit(1)

    # Basic sanity checks
    if len(token) < 50:
        print(f"\n  ✗  Token looks too short ({len(token)} chars). "
              f"Dhan tokens are typically 200-600 chars. Check you copied the full token.")
        sys.exit(1)

    # Check expiry
    exp_dt = decode_expiry(token)
    now    = datetime.now()

    print()
    if exp_dt:
        if exp_dt < now:
            print(f"  ✗  This token EXPIRED at {exp_dt.strftime('%Y-%m-%d %H:%M')}.")
            print("     Get a fresh one from the Dhan app and try again.")
            sys.exit(1)
        else:
            mins = int((exp_dt - now).total_seconds() / 60)
            hrs  = mins // 60
            print(f"  ✓  Token valid — expires at {exp_dt.strftime('%H:%M IST')} "
                  f"({hrs}h {mins % 60}m remaining)")
    else:
        print(f"  ✓  Token present ({len(token)} chars) — expiry not readable, proceeding")

    # Write to .env
    update_env(token)
    print(f"  ✓  Token written to {ENV_FILE}")
    print()
    print("═" * 55)
    print("  READY — start the engine with:")
    print("  python main.py")
    print("═" * 55)
    print()


if __name__ == "__main__":
    main()
