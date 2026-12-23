import pandas as pd
from pathlib import Path

files = list(Path("data").glob("*.parquet"))

if not files:
    print("No Parquet files found.")
else:
    df = pd.concat(
        [pd.read_parquet(file) for file in files],
        ignore_index=True
    )

    print(df.head(20))
    print(f"\nTotal records: {len(df)}")