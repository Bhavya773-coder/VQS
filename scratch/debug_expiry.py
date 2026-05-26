import os
import pandas as pd
from datetime import date, datetime, timedelta
from dhanhq import dhanhq as DhanHQ
from dotenv import load_dotenv

load_dotenv()
_CLIENT_ID = os.getenv("DHAN_CLIENT_ID", "")
_API_TOKEN  = os.getenv("DHAN_API_TOKEN",  "")

def _parse(val):
    s = str(val).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%d-%b-%Y", "%d-%b-%y", "%d-%m-%Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    try:
        return pd.to_datetime(s).date()
    except Exception:
        return None

def debug_all_expiries():
    dhan = DhanHQ(_CLIENT_ID, _API_TOKEN)
    print("Fetching instrument master...")
    df = dhan.fetch_security_list(mode="compact")
    if df is None or df.empty:
        print("Failed to fetch master")
        return

    today = date.today()
    df = df[df["SEM_EXM_EXCH_ID"].astype(str).str.strip() == "NSE"]
    
    for symbol, pattern in [("NIFTY", r"^NIFTY-(?!.*BANK)"), ("BANKNIFTY", r"^BANKNIFTY-")]:
        print(f"\n--- {symbol} ---")
        
        # Options
        opt_df = df[df["SEM_INSTRUMENT_NAME"].astype(str).str.strip() == "OPTIDX"].copy()
        opt_df["_exp"] = opt_df["SEM_EXPIRY_DATE"].apply(_parse)
        opt_sub = opt_df[opt_df["SEM_TRADING_SYMBOL"].astype(str).str.upper().str.match(pattern, na=False)]
        opt_sub = opt_sub[opt_sub["_exp"] >= today]
        
        unique_expiries = sorted(opt_sub["_exp"].unique())
        print("Unique OPTIDX expiries found:")
        for exp in unique_expiries[:5]:
            count = len(opt_sub[opt_sub["_exp"] == exp])
            print(f"  {exp}: {count} strikes")

        # Futures
        fut_df = df[df["SEM_INSTRUMENT_NAME"].astype(str).str.strip() == "FUTIDX"].copy()
        fut_df["_exp"] = fut_df["SEM_EXPIRY_DATE"].apply(_parse)
        fut_sub = fut_df[fut_df["SEM_TRADING_SYMBOL"].astype(str).str.upper().str.match(pattern, na=False)]
        fut_sub = fut_sub[fut_sub["_exp"] >= today]
        
        unique_fut_expiries = sorted(fut_sub["_exp"].unique())
        print("Unique FUTIDX expiries found:")
        for exp in unique_fut_expiries[:3]:
            print(f"  {exp}")

if __name__ == "__main__":
    debug_all_expiries()
