"""
DataPipeline orchestrates the full fetch -> validate -> store flow, and
supports incremental updates so re-running it doesn't waste time or
requests re-fetching data that's already stored.
"""

import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional

from .fetch import Fetcher
from .storage import create_schema, get_latest_stored_date, upsert_prices
from .validate import ValidationReport, validate_and_clean


@dataclass
class PipelineRunResult:
    symbol: str
    rows_fetched: int
    rows_stored: int
    validation_report: ValidationReport
    skipped: bool = False  # True if there was no new data to fetch


class DataPipeline:
    def __init__(self, fetcher: Fetcher, db_path: str = "prices.db"):
        self.fetcher = fetcher
        self.db_path = db_path
        self._conn = sqlite3.connect(db_path)
        create_schema(self._conn)

    def close(self) -> None:
        self._conn.close()

    def run(self, symbol: str, start_date: str, end_date: str) -> PipelineRunResult:
        """Fetches, validates, and stores data for a symbol over an explicit date range."""
        raw_df = self.fetcher.fetch(symbol, start_date, end_date)
        cleaned_df, report = validate_and_clean(raw_df)
        rows_stored = upsert_prices(self._conn, symbol, cleaned_df)

        return PipelineRunResult(
            symbol=symbol,
            rows_fetched=len(raw_df),
            rows_stored=rows_stored,
            validation_report=report,
        )

    def run_incremental(self, symbol: str, end_date: str) -> PipelineRunResult:
        """
        Fetches only data newer than what's already stored for this
        symbol, rather than re-fetching the entire history. This is what
        a scheduled daily job would call: on day one it backfills
        everything, and on every subsequent run it only pulls what's new.
        """
        latest_stored = get_latest_stored_date(self._conn, symbol)

        if latest_stored is None:
            # No data yet: backfill a reasonable default window.
            start_date = (datetime.strptime(end_date, "%Y-%m-%d") - timedelta(days=365)).strftime("%Y-%m-%d")
        else:
            start_date = (datetime.strptime(latest_stored, "%Y-%m-%d") + timedelta(days=1)).strftime("%Y-%m-%d")
            if start_date > end_date:
                # Already fully up to date — nothing new to fetch.
                empty_report = validate_and_clean(
                    self.fetcher.fetch(symbol, end_date, end_date)
                )[1]
                return PipelineRunResult(
                    symbol=symbol, rows_fetched=0, rows_stored=0,
                    validation_report=empty_report,
                    skipped=True,
                )

        return self.run(symbol, start_date, end_date)
