import os
import time
from datetime import datetime, timedelta
import pandas as pd
from dotenv import load_dotenv
from dhanhq import dhanhq

# 1. Load credentials from the .env file
load_dotenv()
client_id = os.getenv("DHAN_CLIENT_ID")
access_token = os.getenv("DHAN_API_TOKEN") or os.getenv("DHAN_ACCESS_TOKEN")

if not client_id or not access_token:
    raise ValueError("Missing Dhan credentials! Verify your .env file setup.")

# 2. Initialize Dhan Client
dhan = dhanhq(client_id, access_token)

# 3. Define target indices with primary configurations and alternative fallbacks
target_indices = [
    {
        "name": "Nifty50",
        "primary": {
            "security_id": "13",
            "exchange_segment": "IDX_I",
            "instrument_type": "INDEX"
        },
        "fallback": None
    },
    {
        "name": "NiftyBank",
        "primary": {
            "security_id": "25",
            "exchange_segment": "IDX_I",
            "instrument_type": "INDEX"
        },
        "fallback": None
    },
    {
        "name": "Sensex",
        "primary": {
            "security_id": "1",
            "exchange_segment": "BSE_INDEX", 
            "instrument_type": "INDEX"
        },
        "fallback": {
            "security_id": "51",
            "exchange_segment": "IDX_I", 
            "instrument_type": "INDEX"
        }
    }
]

# Define timeframe dates (Format: YYYY-MM-DD)
start_date_str = "2026-01-01"
end_date_str = "2026-05-15"

def chunk_date_range(start_str, end_str, max_days=5):
    """Chunk the date range into blocks of max_days calendar days (Dhan limit)."""
    start = datetime.strptime(start_str, "%Y-%m-%d").date()
    end = datetime.strptime(end_str, "%Y-%m-%d").date()
    
    chunks = []
    curr = start
    while curr <= end:
        chunk_end = min(curr + timedelta(days=max_days - 1), end)
        chunks.append((curr.strftime("%Y-%m-%d"), chunk_end.strftime("%Y-%m-%d")))
        curr = chunk_end + timedelta(days=1)
    return chunks

# 4. Generate chunks
date_chunks = chunk_date_range(start_date_str, end_date_str)
print(f"Divided date range into {len(date_chunks)} chunks for processing.\n")

# 5. Process each index
for index_info in target_indices:
    name = index_info["name"]
    print(f"==================================================")
    print(f"Processing Index: {name}")
    print(f"==================================================")
    
    configs = [index_info["primary"]]
    if index_info["fallback"]:
        configs.append(index_info["fallback"])
        
    success = False
    
    for cfg_idx, cfg in enumerate(configs):
        sec_id = cfg["security_id"]
        exch_seg = cfg["exchange_segment"]
        inst_type = cfg["instrument_type"]
        
        cfg_name = "Primary" if cfg_idx == 0 else "Fallback"
        print(f"  Attempting with {cfg_name} Config -> ID: {sec_id}, Segment: {exch_seg}")
        
        all_rows = []
        failed_chunks = 0
        
        for idx, (from_date, to_date) in enumerate(date_chunks):
            print(f"    [{idx+1}/{len(date_chunks)}] Fetching {from_date} to {to_date}...", end="", flush=True)
            
            try:
                # Correct API call is intraday_minute_data (interval must be integer 1, not string "1")
                resp = dhan.intraday_minute_data(
                    security_id=sec_id,
                    exchange_segment=exch_seg,
                    instrument_type=inst_type,
                    from_date=from_date,
                    to_date=to_date,
                    interval=1
                )
                
                if resp.get('status') == 'success' and 'data' in resp:
                    data = resp['data']
                    opens = data.get('open', [])
                    highs = data.get('high', [])
                    lows = data.get('low', [])
                    closes = data.get('close', [])
                    vols = data.get('volume', [])
                    timestamps = data.get('timestamp', [])
                    
                    chunk_bars = 0
                    for i in range(len(opens)):
                        ts = datetime.fromtimestamp(timestamps[i]).strftime('%Y-%m-%d %H:%M:%S') if timestamps else ""
                        all_rows.append({
                            "timestamp": ts,
                            "open": float(opens[i]),
                            "high": float(highs[i]),
                            "low": float(lows[i]),
                            "close": float(closes[i]),
                            "volume": int(vols[i]) if i < len(vols) else 0
                        })
                        chunk_bars += 1
                    
                    print(f" Success ({chunk_bars} bars)")
                else:
                    remark = resp.get('remarks', 'Empty response or unauthorized.')
                    print(f" Failed: {remark}")
                    failed_chunks += 1
                    
            except Exception as e:
                print(f" Error: {str(e)}")
                failed_chunks += 1
                
            # Respect API limits with a brief delay
            time.sleep(0.5)
            
        # If we successfully collected a reasonable amount of data, save it and proceed
        if len(all_rows) > 0 and failed_chunks < len(date_chunks):
            df = pd.DataFrame(all_rows)
            # Remove duplicate timestamps just in case
            df = df.drop_duplicates(subset=["timestamp"])
            df = df.sort_values("timestamp").reset_index(drop=True)
            
            csv_filename = f"dhan_{name.lower()}_1min_data.csv"
            df.to_csv(csv_filename, index=False)
            print(f"\n  --> SUCCESS: Saved {len(df)} rows to {csv_filename}\n")
            success = True
            break
        else:
            print(f"\n  --> {cfg_name} configuration failed to gather data.\n")
            
    if not success:
        print(f"\n  [ERROR] All configurations failed for index: {name}\n")
        
print("\nAll tasks completed!")
