import os
from dhanhq import dhanhq as DhanHQ
from dotenv import load_dotenv

load_dotenv()
_CLIENT_ID = os.getenv("DHAN_CLIENT_ID", "")
_API_TOKEN  = os.getenv("DHAN_API_TOKEN",  "")

def check_order_status():
    dhan = DhanHQ(_CLIENT_ID, _API_TOKEN)
    order_ids = ["32226042747904", "23226042731304", "23226042731404", "34226042728104"]
    
    for oid in order_ids:
        print(f"Checking order {oid}...")
        resp = dhan.get_order_by_id(oid)
        print(f"Response: {resp}")
        print("-" * 40)

if __name__ == "__main__":
    check_order_status()
