import pandas as pd


def drop_duplicate_prices(df: pd.DataFrame) -> pd.DataFrame:
    """Return one row per (ticker, date)."""
    return df.drop_duplicates(subset=["ticker", "date"], keep="last")