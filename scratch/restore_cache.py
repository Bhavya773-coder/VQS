import json
from datetime import datetime

# Common signal defaults
def make_sig(inst, strike, entry, sl, t1, t2, sec_id, ts, strat="VWAP"):
    return {
        "strategy_id": strat,
        "instrument": inst,
        "direction": "CE",
        "side": "BUY",
        "strike": strike,
        "entry_premium": entry,
        "sl_premium": sl,
        "t1_premium": t1,
        "t2_premium": t2,
        "delta": 0.5,
        "sl_distance_index": 200.0,
        "confidence": 0.7,
        "regime_required": ["LOW", "TRENDING", "SPIKE"],
        "timestamp": ts,
        "notes": "Restored from logs",
        "security_id": sec_id,
        "lot_size": 30 if inst == "BANKNIFTY" else 65,
        "final_lots": 1
    }

cache = {
    "session_pnl": 0.0,
    "open_positions": {
        "1782715f": {
            "signal": make_sig("BANKNIFTY", 55500.0, 1233.0, 992.68, 1516.58, 1756.89, "67280", "2026-05-04T10:01:00.637350"),
            "entry_premium": 1233.0, "fill_price": 1228.55, "hard_sl": 992.68,
            "entry_ts": "2026-05-04T10:01:01.324183", "phase": 1, "peak_premium": 1228.55
        },
        "f299432a": {
            "signal": make_sig("NIFTY", 24250.0, 131.6, 72.30, 200.98, 260.29, "74169", "2026-05-04T10:06:00.108494"),
            "entry_premium": 131.6, "fill_price": 129.85, "hard_sl": 72.30,
            "entry_ts": "2026-05-04T10:06:00.817119", "phase": 1, "peak_premium": 129.85
        },
        "bed9dcee": {
            "signal": make_sig("BANKNIFTY", 55500.0, 1221.65, 980.34, 1506.39, 1747.7, "67280", "2026-05-04T10:08:00.167538"),
            "entry_premium": 1221.65, "fill_price": 1191.90, "hard_sl": 980.34,
            "entry_ts": "2026-05-04T10:08:00.772846", "phase": 1, "peak_premium": 1191.90
        },
        "9667f508": {
            "signal": make_sig("NIFTY", 24250.0, 117.1, 55.63, 189.03, 250.5, "74169", "2026-05-04T10:12:00.224268"),
            "entry_premium": 117.1, "fill_price": 116.00, "hard_sl": 55.63,
            "entry_ts": "2026-05-04T10:12:00.832102", "phase": 1, "peak_premium": 116.00
        },
        "e03a22f4": {
            "signal": make_sig("NIFTY", 24200.0, 124.75, 76.33, 181.4, 229.83, "74167", "2026-05-04T10:19:00.214757", strat="MEAN_REV"),
            "entry_premium": 124.75, "fill_price": 125.35, "hard_sl": 76.33,
            "entry_ts": "2026-05-04T10:19:02.418591", "phase": 1, "peak_premium": 125.35
        },
        "c7e4cfba": {
            "signal": make_sig("NIFTY", 24200.0, 124.75, 66.64, 192.73, 250.84, "74167", "2026-05-04T10:19:00.213584"),
            "entry_premium": 124.75, "fill_price": 125.35, "hard_sl": 66.64,
            "entry_ts": "2026-05-04T10:19:02.420444", "phase": 1, "peak_premium": 125.35
        }
    },
    "updated_at": datetime.now().isoformat()
}

with open("market_state_cache.json", "w") as f:
    json.dump(cache, f, indent=2)

print("market_state_cache.json restored with 6 active trades (v2 with all fields).")
