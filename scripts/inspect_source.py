from pathlib import Path
import pandas as pd

RAW_DIR = Path("data/raw")

for file_path in sorted(RAW_DIR.glob("*.csv")):
    total_rows = 0
    columns = None

    for chunk in pd.read_csv(file_path, chunksize=100_000):
        total_rows += len(chunk)
        if columns is None:
            columns = chunk.columns.tolist()

    print(f"{file_path.name}: {total_rows:,} rows")
    print(f"Columns: {columns}")
    print("-" * 60)