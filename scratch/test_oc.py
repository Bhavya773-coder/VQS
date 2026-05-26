import os, sys, datetime
sys.path.append("d:/dhan_scalper")
from core.config import DHAN_CLIENT_ID, DHAN_API_TOKEN
from dhanhq import dhanhq
dhan = dhanhq(DHAN_CLIENT_ID, DHAN_API_TOKEN)

for symbol, scrip in [("NIFTY", 13), ("BANKNIFTY", 25)]:
    print(f"\n--- {symbol} ---")
    df = dhan.fetch_security_list("compact")
    if df is not None:
        mask = (df["SEM_EXM_EXCH_ID"] == "NSE") & (df["SEM_INSTRUMENT_NAME"] == "OPTIDX")
        pattern = f"^{symbol}-(?!.*BANK)" if symbol == "NIFTY" else f"^{symbol}-"
        sub = df[mask & df["SEM_TRADING_SYMBOL"].str.match(pattern)]
        if not sub.empty:
            sub["_exp"] = sub["SEM_EXPIRY_DATE"].apply(lambda x: datetime.datetime.strptime(str(x).strip().split()[0], "%Y-%m-%d").date() if isinstance(x, str) else x)
            sub = sub[sub["_exp"] >= datetime.date.today()].sort_values("_exp")
            if not sub.empty:
                exp = str(sub.iloc[0]["_exp"])
                print(f"{symbol} closest expiry from master: {exp}")
                
                resp = dhan.option_chain(scrip, "IDX_I", exp)
                if resp and resp.get("status") == "success":
                    print(f"Option chain SUCCESS for {exp}")
                else:
                    print(f"Option chain FAILED for {exp}: {resp}")
