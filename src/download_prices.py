"""Download raw daily prices from Yahoo Finance; save one Parquet file per ticker.

Run from the project root:
    python src/download_prices.py
"""
from datetime import date
from pathlib import Path

import yfinance as yf

TICKERS = [
    "AAPL", "TSLA", "MSFT", "AMZN", "GOOGL", "META", "NVDA", "JPM", "BAC", "GS",
    "V", "MA", "JNJ", "PFE", "XOM", "CVX", "KO", "PEP", "WMT", "DIS",
]
START = "2019-01-01"
END = "2025-01-01"  # exclusive: last day included is 31 Dec 2024
OUTPUT_DIR = Path("data/raw/prices") / f"ingest_date={date.today().isoformat()}"


def download_all(tickers, start, end):
    """One call for all tickers. Returns a wide table with two column levels (Price, Ticker)."""
    return yf.download(
        tickers,
        start=start,
        end=end,
        auto_adjust=False,
        actions=True,
        progress=False,
        threads=False
    )


def extract_ticker(wide, ticker):
    """Return one ticker's columns, with the ticker level dropped."""
    return wide.xs(ticker, axis=1, level="Ticker")


def has_data(df):
    """Return True if this ticker came back with at least one row of real values."""
    remaining = df.dropna(how="all")
    return len(remaining) > 0


def main():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    wide = download_all(TICKERS, START, END)

    saved, failed = [], []
    for ticker in TICKERS:
        df = extract_ticker(wide, ticker)
        if not has_data(df):
            failed.append(ticker)
            continue
        df.to_parquet(OUTPUT_DIR / f"{ticker}.parquet")
        saved.append(ticker)

    print(f"Saved {len(saved)} tickers: {saved}")
    if failed:
        print(f"FAILED {len(failed)} tickers: {failed}")
        raise SystemExit(1)


if __name__ == "__main__":
    main()