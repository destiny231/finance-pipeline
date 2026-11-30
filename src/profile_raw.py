"""First look at the raw price files: rows, date range, nulls and duplicate dates per ticker."""
from pathlib import Path

import pandas as pd

RAW_DIR = Path("data/raw/prices")


def profile_file(path: Path) -> dict:
    """Return a one-row summary of one raw price file."""
    df = pd.read_parquet(path)
    return {
        "ticker": path.stem,
        "rows": len(df),
        "first_date": df.index.min().date(),
        "last_date": df.index.max().date(),
        "null_values": int(df.isna().sum().sum()),
        "duplicate_dates": int(df.index.duplicated().sum()),
    }


def main():
    rows = [profile_file(p) for p in sorted(RAW_DIR.glob("*.parquet"))]
    report = pd.DataFrame(rows)
    print(report.to_string(index=False))
    print(f"\nFiles: {len(report)}, total rows: {report['rows'].sum()}")


if __name__ == "__main__":
    main()