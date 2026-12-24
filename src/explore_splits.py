"""Explore stock splits in the raw files: which tickers split, and how Close and Adj Close behave."""
from pathlib import Path

import pandas as pd

RAW_DIR = Path("data/raw/prices")


def load_all() -> pd.DataFrame:
    """Read every raw file into one table, adding the ticker from the file name."""
    frames = []
    for path in sorted(RAW_DIR.glob("*.parquet")):
        df = pd.read_parquet(path)
        df["ticker"] = path.stem
        frames.append(df)
    return pd.concat(frames)


def split_days(prices: pd.DataFrame) -> pd.DataFrame:
    """Return only the rows where a split happened."""
    return prices[prices["Stock Splits"] != 0].sort_index()


def around(prices: pd.DataFrame, ticker: str, date, days: int = 2) -> pd.DataFrame:
    """Show one ticker's prices and daily returns for a few days either side of a date."""
    t = prices[prices["ticker"] == ticker].sort_index()
    t = t.assign(
        close_ret=t["Close"].pct_change(),
        adj_ret=t["Adj Close"].pct_change(),
    )
    pos = t.index.get_loc(pd.Timestamp(date))
    cols = ["Close", "Adj Close", "close_ret", "adj_ret", "Stock Splits"]
    return t.iloc[pos - days : pos + days + 1][cols]


def main():
    prices = load_all()
    splits = split_days(prices)
    print(splits[["ticker", "Stock Splits"]].to_string())

    for date, row in splits.iterrows():
        print(f"\n{row['ticker']}: {row['Stock Splits']}-for-1 split on {date.date()}")
        print(around(prices, row["ticker"], date).round(4).to_string())


if __name__ == "__main__":
    main()