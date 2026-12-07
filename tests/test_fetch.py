import sys
from types import SimpleNamespace

import pandas as pd

from datapipeline import YahooFinanceFetcher


def test_yahoo_fetcher_includes_requested_end_date(monkeypatch):
    observed = {}
    data = pd.DataFrame(
        {
            "Open": [100.0],
            "High": [102.0],
            "Low": [99.0],
            "Close": [101.0],
            "Volume": [1000],
        },
        index=pd.to_datetime(["2024-01-31"]),
    )
    data.index.name = "Date"

    def download(symbol, *, start, end, progress):
        observed.update(symbol=symbol, start=start, end=end, progress=progress)
        return data

    monkeypatch.setitem(
        sys.modules,
        "yfinance",
        SimpleNamespace(download=download),
    )

    result = YahooFinanceFetcher().fetch("AAPL", "2024-01-01", "2024-01-31")

    assert observed == {
        "symbol": "AAPL",
        "start": "2024-01-01",
        "end": "2024-02-01",
        "progress": False,
    }
    assert result["date"].iloc[0] == pd.Timestamp("2024-01-31")
