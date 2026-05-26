import os
import json
from dhanhq import dhanhq as DhanHQ
from dotenv import load_dotenv

load_dotenv()
_CLIENT_ID = os.getenv("DHAN_CLIENT_ID", "")
_API_TOKEN  = os.getenv("DHAN_API_TOKEN",  "")

def test_wrong_expiry():
    dhan = DhanHQ(_CLIENT_ID, _API_TOKEN)
    symbol = "NIFTY"
    scrip = 13
    segment = "IDX_I"
    expiry = "2026-04-30" # Incorrect expiry (not in our list)
    
    print(f"Testing OC for {symbol} expiry {expiry}...")
    resp = dhan.option_chain(scrip, segment, expiry)
    print("Response structure for WRONG expiry:")
    print(json.dumps(resp, indent=2))

if __name__ == "__main__":
    test_wrong_expiry()
