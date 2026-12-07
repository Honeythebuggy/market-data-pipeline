"""
Fetchers are responsible for retrieving raw OHLCV (open/high/low/close/
volume) price data from some source, and returning it as a pandas
DataFrame in a standard format. Keeping this behind an abstract
interface means the rest of the pipeline (validation, storage) never
needs to know or care where the data actually came from.

Two implementations are provided:
- SyntheticFetcher: generates reproducible synthetic data with no
  external dependencies, used for the example and all tests. This lets
  the pipeline's logic be demonstrated and tested without requiring a
  live internet connection or an API key.
- YahooFinanceFetcher: fetches real historical data via the `yfinance`
  package. This requires internet access and is not exercised by the
  test suite (tests must be deterministic and runnable offline), but it
  shows how a real data source plugs into the same interface with zero
  changes to any other part of the pipeline.
"""

from abc import ABC, abstractmethod
from datetime import datetime, timedelta
from typing import Optional

import numpy as np
import pandas as pd


class Fetcher(ABC):
    """Abstract base class for all price data fetchers."""

    @abstractmethod
    def fetch(self, symbol: str, start_date: str, end_date: str) -> pd.DataFrame:
        """
        Returns a DataFrame with columns: date, open, high, low, close, volume.
        Dates are inclusive of start_date and end_date.
        """
        raise NotImplementedError


class SyntheticFetcher(Fetcher):
    """
    Generates reproducible synthetic daily OHLCV data via geometric
    Brownian motion for the closing price, with open/high/low derived
    from it and volume drawn from a log-normal distribution. Used so the
    rest of the pipeline can be developed, tested, and demonstrated
    without depending on a live data provider or network access.
    """

    def __init__(self, seed: int = 42, annual_drift: float = 0.08, annual_volatility: float = 0.25):
        self.seed = seed
        self.annual_drift = annual_drift
        self.annual_volatility = annual_volatility

    def fetch(self, symbol: str, start_date: str, end_date: str) -> pd.DataFrame:
        dates = pd.bdate_range(start=start_date, end=end_date)
        num_days = len(dates)
        if num_days == 0:
            return pd.DataFrame(columns=["date", "open", "high", "low", "close", "volume"])

        # Seed derived from the symbol so different symbols get different
        # (but still reproducible) price paths.
        rng = np.random.default_rng(self.seed + sum(ord(c) for c in symbol))

        dt = 1 / 252
        drift = (self.annual_drift - 0.5 * self.annual_volatility ** 2) * dt
        vol = self.annual_volatility * np.sqrt(dt)
        shocks = rng.standard_normal(num_days)
        close = 100.0 * np.exp(np.cumsum(drift + vol * shocks))

        open_ = np.roll(close, 1)
        open_[0] = close[0]

        # high/low must be derived from BOTH open and close (whichever is
        # actually more extreme that day), or a day with a large jump
        # between yesterday's close (today's open) and today's close would
        # produce an open or close outside the high/low range - exactly the
        # kind of inconsistency validate_and_clean() is designed to catch.
        day_high = np.maximum(open_, close)
        day_low = np.minimum(open_, close)
        extra_range_pct = np.abs(rng.normal(loc=0.005, scale=0.003, size=num_days))
        high = day_high * (1 + extra_range_pct)
        low = day_low * (1 - extra_range_pct)

        volume = rng.lognormal(mean=13, sigma=0.5, size=num_days).astype(int)

        return pd.DataFrame({
            "date": dates,
            "open": open_,
            "high": high,
            "low": low,
            "close": close,
            "volume": volume,
        })


class YahooFinanceFetcher(Fetcher):
    """
    Fetches real historical price data from Yahoo Finance via the
    `yfinance` package. Requires `pip install yfinance` and an active
    internet connection — this class is not used in the automated test
    suite for that reason, but demonstrates how a real external data
    source integrates with the same Fetcher interface as the synthetic
    one, with no changes needed anywhere else in the pipeline.
    """

    def fetch(self, symbol: str, start_date: str, end_date: str) -> pd.DataFrame:
        try:
            import yfinance as yf
        except ImportError as exc:
            raise ImportError(
                "YahooFinanceFetcher requires the 'yfinance' package. "
                "Install it with: pip install yfinance"
            ) from exc

        exclusive_end = (
            datetime.strptime(end_date, "%Y-%m-%d") + timedelta(days=1)
        ).strftime("%Y-%m-%d")
        raw = yf.download(symbol, start=start_date, end=exclusive_end, progress=False)
        if raw.empty:
            return pd.DataFrame(columns=["date", "open", "high", "low", "close", "volume"])

        raw = raw.reset_index()
        raw.columns = [str(c).lower() for c in raw.columns]
        return raw[["date", "open", "high", "low", "close", "volume"]]
