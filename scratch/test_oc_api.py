import os
import json
from dhanhq import dhanhq as DhanHQ
from dotenv import load_dotenv

load_dotenv()
_CLIENT_ID = os.getenv("DHAN_CLIENT_ID", "")
_API_TOKEN  = os.getenv("DHAN_API_TOKEN",  "")

def test_oc_keys():
    dhan = DhanHQ(_CLIENT_ID, _API_TOKEN)
    symbol = "NIFTY"
    scrip = 13
    segment = "IDX_I"
    expiry = "2026-04-28"
    
    print(f"Testing OC for {symbol} expiry {expiry}...")
    resp = dhan.option_chain(scrip, segment, expiry)
    
    data_payload = resp.get("data", {})
    inner_data = data_payload.get("data", {})
    oc = inner_data.get("oc", {})
    
    if oc:
        first_key = list(oc.keys())[0]
        ce = oc[first_key].get("ce", {})
        print(f"CE Keys: {list(ce.keys())}")
        print(f"CE Data: {ce}")

if __name__ == "__main__":
    test_oc_keys()
