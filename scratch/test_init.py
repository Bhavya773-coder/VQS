import os, sys
sys.path.append("d:/dhan_scalper")
from core.config import DHAN_CLIENT_ID, DHAN_API_TOKEN
from dhanhq import dhanhq as DhanHQ
import inspect
print(inspect.signature(DhanHQ.__init__))
try:
    dhan = DhanHQ(client_id=DHAN_CLIENT_ID, access_token=DHAN_API_TOKEN)
    print("kwargs init success")
except Exception as e:
    print("kwargs init failed", e)

try:
    dhan = DhanHQ(DHAN_CLIENT_ID, DHAN_API_TOKEN)
    print("args init success")
except Exception as e:
    print("args init failed", e)
