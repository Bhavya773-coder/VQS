
import os
import datetime
from dhanhq import dhanhq as DhanHQ
from dotenv import load_dotenv

load_dotenv()
dhan = DhanHQ(os.getenv("DHAN_CLIENT_ID"), os.getenv("DHAN_API_TOKEN"))

scrip = 66691
segment = "NSE_FNO"

print(f"Searching for active expiries for {scrip} {segment}...")
today = datetime.date.today()
for i in range(15):
    expiry = (today + datetime.timedelta(days=i)).strftime("%Y-%m-%d")
    try:
        resp = dhan.option_chain(scrip, segment, expiry)
        if resp.get("status") == "success":
            oc = resp.get("data", {}).get("oc", [])
            if oc:
                print(f"FOUND ACTIVE EXPIRY: {expiry} (Count: {len(oc)})")
                break
            else:
                pass # print(f"Expiry {expiry} is valid but empty")
        else:
            pass # print(f"Expiry {expiry} is invalid: {resp.get('data')}")
    except Exception as e:
        print(f"Error for {expiry}: {e}")
