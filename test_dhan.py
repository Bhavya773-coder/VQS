import os, sys
sys.path.append("d:/dhan_scalper")
from core.config import DHAN_CLIENT_ID, DHAN_API_TOKEN
from dhanhq import dhanhq
dhan = dhanhq(DHAN_CLIENT_ID, DHAN_API_TOKEN)
print(dhan.option_chain(13, "IDX_I", "2026-05-21")) # Check NIFTY date, maybe?
