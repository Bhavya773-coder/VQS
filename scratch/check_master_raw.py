import os
import pandas as pd
from datetime import date, datetime
from dhanhq import dhanhq as DhanHQ
from dotenv import load_dotenv

load_dotenv()
_CLIENT_ID = os.getenv("DHAN_CLIENT_ID", "")
_API_TOKEN  = os.getenv("DHAN_API_TOKEN",  "")

def check_master_raw():
    dhan = DhanHQ(_CLIENT_ID, _API_TOKEN)
    df = dhan.fetch_security_list(mode="compact")
    if df is None or df.empty:
        return

    df = df[df["SEM_EXM_EXCH_ID"].astype(str).str.strip() == "NSE"]
    
    for symbol, pattern in [("NIFTY", r"^NIFTY-(?!.*BANK)"), ("BANKNIFTY", r"^BANKNIFTY-")]:
        print(f"\n--- {symbol} ---")
        sub = df[df["SEM_TRADING_SYMBOL"].astype(str).str.upper().str.match(pattern, na=False)]
        
        # FUTIDX
        futs = sub[sub["SEM_INSTRUMENT_NAME"].astype(str).str.strip() == "FUTIDX"]
        print("FUTIDX rows (first 3):")
        print(futs[["SEM_TRADING_SYMBOL", "SEM_EXPIRY_DATE"]].head(3))
        
        # OPTIDX
        opts = sub[sub["SEM_INSTRUMENT_NAME"].astype(str).str.strip() == "OPTIDX"]
        print("OPTIDX expiries (unique):")
        print(opts["SEM_EXPIRY_DATE"].unique()[:5])

if __name__ == "__main__":
    check_master_raw()
