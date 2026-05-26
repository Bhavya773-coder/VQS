import os
import pandas as pd
from datetime import date, datetime
from dhanhq import dhanhq as DhanHQ
from dotenv import load_dotenv

load_dotenv()
_CLIENT_ID = os.getenv("DHAN_CLIENT_ID", "")
_API_TOKEN  = os.getenv("DHAN_API_TOKEN",  "")

def check_strike_exists():
    dhan = DhanHQ(_CLIENT_ID, _API_TOKEN)
    df = dhan.fetch_security_list(mode="compact")
    if df is None or df.empty:
        return

    df = df[df["SEM_EXM_EXCH_ID"].astype(str).str.strip() == "NSE"]
    nifty = df[df["SEM_TRADING_SYMBOL"].astype(str).str.upper().str.match(r"^NIFTY-(?!.*BANK)", na=False)]
    
    expiry = "2026-04-28"
    strike = 23550.0
    
    opts = nifty[(nifty["SEM_INSTRUMENT_NAME"].astype(str).str.strip() == "OPTIDX") & 
                 (nifty["SEM_EXPIRY_DATE"].str.startswith(expiry))]
    
    match = opts[opts["SEM_STRIKE_PRICE"].astype(float) == strike]
    
    if not match.empty:
        print(f"Found strike {strike} for expiry {expiry}:")
        print(match[["SEM_TRADING_SYMBOL", "SEM_SMST_SECURITY_ID", "SEM_OPTION_TYPE"]])
    else:
        print(f"Strike {strike} NOT found for expiry {expiry}")
        print(f"Total strikes for this expiry: {len(opts)}")
        if not opts.empty:
             print(f"Strike range: {opts['SEM_STRIKE_PRICE'].astype(float).min()} - {opts['SEM_STRIKE_PRICE'].astype(float).max()}")

if __name__ == "__main__":
    check_strike_exists()
