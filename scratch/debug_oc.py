
import os
import logging
from dhanhq import dhanhq as DhanHQ
from dotenv import load_dotenv

logging.basicConfig(level=logging.INFO)
load_dotenv()

client_id = os.getenv("DHAN_CLIENT_ID")
access_token = os.getenv("DHAN_API_TOKEN")

dhan = DhanHQ(client_id, access_token)

def test_oc(scrip, segment, expiry):
    print(f"\n--- Testing {scrip} {segment} {expiry} ---")
    try:
        resp = dhan.option_chain(scrip, segment, expiry)
        if resp.get("status") == "success":
            oc = resp.get("data", {}).get("oc", [])
            print(f"Count: {len(oc)}")
        else:
            print("Error:", resp.get("data"))
    except Exception as e:
        print("Exception:", e)

# NIFTY
test_oc(13, "IDX_I", "2026-04-28")
test_oc(13, "IDX_I", "2026-04-30")
test_oc(25, "IDX_I", "2026-04-30")
