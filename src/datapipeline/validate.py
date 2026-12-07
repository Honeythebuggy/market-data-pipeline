"""
Data validation and cleaning for OHLCV price data.

Real market data feeds are never perfectly clean — providers occasionally
return missing rows, duplicate rows, prices that violate basic
consistency rules (e.g. a high lower than the close), or single-day
price jumps large enough to suggest a data error (a stock rarely moves
50% in a day without a well-known reason). A production data pipeline
must check for these systematically rather than assuming the source is
correct, since bad data silently propagates into every downstream
calculation.
"""

from dataclasses import dataclass, field
from typing import List

import numpy as np
import pandas as pd

REQUIRED_COLUMNS = ["date", "open", "high", "low", "close", "volume"]


@dataclass
class ValidationReport:
    """Summarizes the data quality issues found (and fixed) during validation."""
    rows_in: int
    rows_out: int
    duplicate_dates_removed: int = 0
    negative_price_rows_removed: int = 0
    high_low_inconsistent_rows_removed: int = 0
    large_price_jump_dates: List[str] = field(default_factory=list)
    missing_data_rows_removed: int = 0

    def __str__(self) -> str:
        lines = [
            f"Rows in:  {self.rows_in}",
            f"Rows out: {self.rows_out}",
            f"Rows with missing required values removed: {self.missing_data_rows_removed}",
            f"Duplicate dates removed:        {self.duplicate_dates_removed}",
            f"Negative/zero price rows removed: {self.negative_price_rows_removed}",
            f"High/low inconsistent rows removed: {self.high_low_inconsistent_rows_removed}",
        ]
        if self.large_price_jump_dates:
            lines.append(f"Flagged large price jumps (kept, not removed): {self.large_price_jump_dates}")
        return "\n".join(lines)


def validate_and_clean(
    df: pd.DataFrame, large_jump_threshold: float = 0.20
) -> tuple[pd.DataFrame, ValidationReport]:
    """
    Runs a series of data quality checks on raw OHLCV data, removing rows
    that fail hard consistency rules and flagging (but keeping) rows with
    unusually large price jumps, since those may be real events rather
    than data errors and shouldn't be silently discarded.

    Args:
        df: raw OHLCV DataFrame with columns matching REQUIRED_COLUMNS
        large_jump_threshold: a single-day |return| above this fraction
            (default 20%) is flagged for review

    Returns:
        (cleaned_df, ValidationReport)
    """
    if not isinstance(df, pd.DataFrame):
        raise TypeError("Input data must be a pandas DataFrame")

    duplicated_cols = df.columns[df.columns.duplicated()].tolist()
    if duplicated_cols:
        raise ValueError(f"Input DataFrame has duplicate columns: {duplicated_cols}")

    missing_cols = set(REQUIRED_COLUMNS) - set(df.columns)
    if missing_cols:
        raise ValueError(
            f"Input DataFrame is missing required columns: {sorted(missing_cols)}"
        )

    rows_in = len(df)
    df = df.copy()

    missing_data_mask = df[REQUIRED_COLUMNS].isna().any(axis=1)
    missing_data_rows_removed = int(missing_data_mask.sum())
    df = df.loc[~missing_data_mask].copy()

    parsed_dates = pd.to_datetime(df["date"], errors="coerce")
    invalid_dates = parsed_dates.isna()
    if invalid_dates.any():
        examples = df.loc[invalid_dates, "date"].head(3).tolist()
        raise ValueError(f"Input DataFrame has invalid dates in 'date': {examples}")
    df["date"] = parsed_dates

    numeric_cols = ["open", "high", "low", "close", "volume"]
    for column in numeric_cols:
        converted = pd.to_numeric(df[column], errors="coerce")
        invalid_values = converted.isna()
        if invalid_values.any():
            examples = df.loc[invalid_values, column].head(3).tolist()
            raise ValueError(
                f"Input DataFrame has non-numeric values in '{column}': {examples}"
            )
        if not np.isfinite(converted).all():
            raise ValueError(f"Input DataFrame has non-finite values in '{column}'")
        df[column] = converted

    fractional_volume = df["volume"] % 1 != 0
    if fractional_volume.any():
        examples = df.loc[fractional_volume, "volume"].head(3).tolist()
        raise ValueError(
            f"Input DataFrame has non-integer values in 'volume': {examples}"
        )

    duplicate_dates_removed = int(df.duplicated(subset="date").sum())
    df = df.drop_duplicates(subset="date", keep="first")

    price_cols = ["open", "high", "low", "close"]
    negative_mask = (df[price_cols] <= 0).any(axis=1) | (df["volume"] < 0)
    negative_price_rows_removed = int(negative_mask.sum())
    df = df[~negative_mask]

    inconsistent_mask = (
        (df["high"] < df["low"])
        | (df["high"] < df["open"])
        | (df["high"] < df["close"])
        | (df["low"] > df["open"])
        | (df["low"] > df["close"])
    )
    high_low_inconsistent_rows_removed = int(inconsistent_mask.sum())
    df = df[~inconsistent_mask]

    df = df.sort_values("date").reset_index(drop=True)

    large_price_jump_dates: List[str] = []
    if len(df) > 1:
        daily_returns = df["close"].pct_change()
        flagged = df.loc[daily_returns.abs() > large_jump_threshold, "date"]
        large_price_jump_dates = [d.strftime("%Y-%m-%d") for d in flagged]

    report = ValidationReport(
        rows_in=rows_in,
        rows_out=len(df),
        missing_data_rows_removed=missing_data_rows_removed,
        duplicate_dates_removed=duplicate_dates_removed,
        negative_price_rows_removed=negative_price_rows_removed,
        high_low_inconsistent_rows_removed=high_low_inconsistent_rows_removed,
        large_price_jump_dates=large_price_jump_dates,
    )
    return df, report
