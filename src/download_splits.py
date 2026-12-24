"""Download the full split history for every ticker and save it as one dated raw file."""
from datetime import date
from pathlib import Path

import pandas as pd
import yfinance as yf

from download_prices import TICKERS

OUTPUT_DIR = Path("data/raw/splits") / f"ingest_date={date.today().isoformat()}"
WINDOW_START = "2019-01-01"
WINDOW_END = "2024-12-31"


def fetch_splits(ticker: str) -> pd.DataFrame:
    """Return one ticker's full split history as rows of (ticker, date, ratio)."""
    s = yf.Ticker(ticker).splits
    df = s.rename("ratio").reset_index()
    df.columns = ["date", "ratio"]
    df["date"] = df["date"].dt.tz_localize(None).dt.normalize()
    df["ticker"] = ticker
    return df[["ticker", "date", "ratio"]]


def main():
    frames, failed = [], []
    for ticker in TICKERS:
        try:
            frames.append(fetch_splits(ticker))
        except Exception as e: # noqa: BLE001 - any one ticker's failure is reported and fails the run at the end
            print(f"{ticker}: failed ({e})")
            failed.append(ticker)

    splits = pd.concat(frames, ignore_index=True)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    splits.to_parquet(OUTPUT_DIR / "splits.parquet", index=False)
    print(f"Saved {len(splits)} splits for {splits['ticker'].nunique()} tickers to {OUTPUT_DIR}")

    no_history = sorted(set(TICKERS) - set(splits["ticker"]))
    print(f"Tickers with no split history: {no_history}")

    in_window = splits[splits["date"].between(WINDOW_START, WINDOW_END)]
    after_window = splits[splits["date"] > WINDOW_END]
    print(f"\nSplits inside {WINDOW_START} to {WINDOW_END}: {len(in_window)}")
    print(in_window.to_string(index=False))
    print(f"\nSplits after {WINDOW_END}: {len(after_window)}")
    print(after_window.to_string(index=False))

    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()