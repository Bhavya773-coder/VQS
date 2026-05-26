import pandas as pd

df = pd.read_csv("security_id_list.csv", low_memory=False)

# Let's inspect security_id 13, 25, 1
ids = [1, 13, 25]
matched = df[df["SEM_SMST_SECURITY_ID"].isin(ids)]
print("--- Selected IDs ---")
print(matched[["SEM_SMST_SECURITY_ID", "SEM_EXCH_SEGM", "SEM_INSTRUMENT_NAME", "SEM_TRADING_SYMBOL"]])

# Let's inspect rows with SENSEX, Nifty 50, Nifty Bank in symbol/name
print("\n--- Search by Name ---")
search_terms = ["SENSEX", "NIFTY 50", "NIFTY BANK"]
for term in search_terms:
    sub = df[df["SEM_TRADING_SYMBOL"].str.contains(term, na=False) | df["SEM_INSTRUMENT_NAME"].str.contains(term, na=False)]
    print(f"\nMatches for {term}:")
    print(sub[["SEM_SMST_SECURITY_ID", "SEM_EXCH_SEGM", "SEM_INSTRUMENT_NAME", "SEM_TRADING_SYMBOL"]].head(5))
