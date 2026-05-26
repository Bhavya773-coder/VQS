import sys
sys.path.insert(0, '.')

import os
from datetime import datetime
from utils import audit_logger

# Mock trade snapshots
audit_logger._trade_snapshots = {
    "sig_01": {
        "timestamp": "2026-05-25T13:45:00.123456",
        "instrument": "NIFTY",
        "direction": "CE",
        "regime": "TRENDING",
        "entry_price": 15.50,
        "sl_price": 9.30,
        "t1_price": 22.00,
        "t2_price": 31.00,
        "outcome": "WIN"
    },
    "sig_02": {
        "timestamp": "2026-05-25T14:15:30.654321",
        "instrument": "BANKNIFTY",
        "direction": "PE",
        "regime": "SPIKE",
        "entry_price": 24.00,
        "sl_price": 14.40,
        "t1_price": 34.00,
        "t2_price": 48.00,
        "outcome": "LOSS"
    },
    "sig_03": {
        "timestamp": "2026-05-25T14:30:10.111111",
        "instrument": "NIFTY",
        "direction": "CE",
        "regime": "TRENDING",
        "entry_price": 12.00,
        "sl_price": 7.20,
        "t1_price": 17.00,
        "t2_price": 24.00,
        "outcome": "MISS"
    }
}

# Run generation
print("Generating AI Report...")
audit_logger._generate_ai_report()

report_path = audit_logger.LOG_DIR / f"ai_report_{datetime.now().strftime('%Y%m%d')}.txt"
print(f"Reading generated report: {report_path.name}\n")
if report_path.exists():
    with open(report_path, "r") as f:
        print(f.read())
else:
    print("Report file does not exist!")
