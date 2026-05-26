import os
import pandas as pd
from datetime import date, datetime
from dhanhq import dhanhq as DhanHQ
from dotenv import load_dotenv

load_dotenv()
_CLIENT_ID = os.getenv("DHAN_CLIENT_ID", "")
_API_TOKEN  = os.getenv("DHAN_API_TOKEN",  "")

def check_nifty_expiries():
    dhan = DhanHQ(_CLIENT_ID, _API_TOKEN)
    df = dhan.fetch_security_list(mode="compact")
    if df is None or df.empty:
        return

    df = df[df["SEM_EXM_EXCH_ID"].astype(str).str.strip() == "NSE"]
    nifty = df[df["SEM_TRADING_SYMBOL"].astype(str).str.upper().str.match(r"^NIFTY-(?!.*BANK)", na=False)]
    
    opts = nifty[nifty["SEM_INSTRUMENT_NAME"].astype(str).str.strip() == "OPTIDX"].copy()
    opts["_exp_dt"] = pd.to_datetime(opts["SEM_EXPIRY_DATE"]).dt.date
    
    today = date.today()
    upcoming = sorted(opts[opts["_exp_dt"] >= today]["_exp_dt"].unique())
    
    print("Upcoming NIFTY OPTIDX expiries:")
    for d in upcoming:
        count = len(opts[opts["_exp_dt"] == d])
        print(f"  {d} ({d.strftime('%A')}): {count} strikes")

if __name__ == "__main__":
    check_nifty_expiries()
