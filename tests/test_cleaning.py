import pandas as pd

from src.cleaning import drop_duplicate_prices


def test_removes_duplicate_ticker_date_rows():
    df = pd.DataFrame(
        {
            "ticker": ["AAPL", "AAPL", "MSFT"],
            "date": ["2024-12-31", "2024-12-31", "2024-12-31"],
            "close": [250.0, 250.0, 420.0],
        }
    )

    result = drop_duplicate_prices(df)

    assert len(result) == 2

def test_keeps_last_copy_of_duplicate():
    df = pd.DataFrame(
        {
            "ticker": ["AAPL", "AAPL"],
            "date": ["2024-12-31", "2024-12-31"],
            "close": [250.0, 260.0],
        }
    )

    result = drop_duplicate_prices(df)

    assert len(result) == 1
    assert result["close"].iloc[0] == 260.0