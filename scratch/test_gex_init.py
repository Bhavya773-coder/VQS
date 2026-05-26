import sys
sys.path.insert(0, '.')

import numpy as np
from core.market_state import MarketState, OptionStrike, OptionGreeks
from core.config import INSTRUMENTS
from core import instrument_master

# Set up mocks
instrument_master.OPTION_STRIKE_IDS = {
    "NIFTY": {
        "24000.0": {"CE": "10001", "PE": "10002"},
        "24050.0": {"CE": "10003", "PE": "10004"},
        "24100.0": {"CE": "10005", "PE": "10006"},
        "24150.0": {"CE": "10007", "PE": "10008"},
        "24200.0": {"CE": "10009", "PE": "10010"},
        "24250.0": {"CE": "10011", "PE": "10012"},
        "24300.0": {"CE": "10013", "PE": "10014"},
        "24350.0": {"CE": "10015", "PE": "10016"},
        "24400.0": {"CE": "10017", "PE": "10018"},
        "24450.0": {"CE": "10019", "PE": "10020"},
        "24500.0": {"CE": "10021", "PE": "10022"},
        "24550.0": {"CE": "10023", "PE": "10024"},
        "24600.0": {"CE": "10025", "PE": "10026"},
        "24650.0": {"CE": "10027", "PE": "10028"},
        "24700.0": {"CE": "10029", "PE": "10030"},
        "24750.0": {"CE": "10031", "PE": "10032"},
        "24800.0": {"CE": "10033", "PE": "10034"},
        "24850.0": {"CE": "10035", "PE": "10036"},
        "24900.0": {"CE": "10037", "PE": "10038"},
    }
}

state = MarketState()
inst = state.get("NIFTY")

# Simulate feed start setup logic (mimicking core/feed_handler.py:start_feed)
boot_ltp = 24450.0
interval = 50
_ATM_RANGE = 15
atm_boot = round(boot_ltp / interval) * interval
strikes = instrument_master.OPTION_STRIKE_IDS["NIFTY"]

vec = inst.vec_chain
for i in range(31):
    strike_val = float(atm_boot + (i - 15) * interval)
    vec.strikes[i] = strike_val
    ids = strikes.get(f"{strike_val:.1f}", strikes.get(str(strike_val), {}))
    ce_id = ids.get("CE")
    pe_id = ids.get("PE")
    if ce_id:
        vec.security_id_index[str(ce_id)] = (i, "CE")
    if pe_id:
        vec.security_id_index[str(pe_id)] = (i, "PE")

print("--- FEED START METADATA ---")
print("Vectorized Strikes shape:", vec.strikes.shape)
print("Vectorized Strikes values:", vec.strikes)
print("Security ID Index mapping count:", len(vec.security_id_index))
print("Security ID Index CE 24450:", vec.security_id_index.get("10020"))

# Sync test mimicking option chain loader refresh sync
new_chain = {}
for i in range(31):
    strike_val = float(atm_boot + (i - 15) * interval)
    new_chain[strike_val] = OptionStrike(
        strike = strike_val,
        ce_ltp = 10.0 + i,
        pe_ltp = 20.0 + i,
        ce_oi = 100 * i,
        pe_oi = 200 * i,
        ce_greeks = OptionGreeks(delta=0.3 + 0.01*i, gamma=0.001 + 0.0001*i),
        pe_greeks = OptionGreeks(delta=-(0.3 + 0.01*i), gamma=0.002 + 0.0001*i)
    )

# Run sync logic
for i, strike_val in enumerate(vec.strikes):
    opt_strike = new_chain.get(float(strike_val))
    if opt_strike:
        vec.ce_ltp[i] = opt_strike.ce_ltp
        vec.pe_ltp[i] = opt_strike.pe_ltp
        vec.ce_oi[i]  = opt_strike.ce_oi
        vec.pe_oi[i]  = opt_strike.pe_oi
        
        vec.ce_delta[i] = float(opt_strike.ce_greeks.delta)
        vec.ce_gamma[i] = float(opt_strike.ce_greeks.gamma)
        vec.pe_delta[i] = float(abs(opt_strike.pe_greeks.delta))
        vec.pe_gamma[i] = float(opt_strike.pe_greeks.gamma)

print("\n--- SYNCHRONIZED MATRIX CHECKS ---")
print("First strike:", vec.strikes[0])
print("First strike CE LTP (expected 10.0):", vec.ce_ltp[0])
print("First strike PE Delta (expected 0.3):", vec.pe_delta[0])
print("First strike CE Gamma (expected 0.001):", vec.ce_gamma[0])

# Verify GEX calculation
# net = ce_gamma * ce_oi - pe_gamma * pe_oi
# For strike 15 (ATM): ce_gamma = 0.0025, ce_oi = 1500, pe_gamma = 0.0035, pe_oi = 3000
net_gex = vec.net_gex(50, 24450.0)
print("\n--- GEX SCORE ---")
print("Vectorized GEX Score:", net_gex)
assert net_gex != 0.0, "GEX Score is unexpectedly 0.0!"
print("GEX SCORE SMOKE TEST: PASSED")
