"""
Tests for validate_and_clean, checked against hand-constructed "dirty"
data with known problems, so we can confirm each specific problem is
actually caught and fixed.
"""

import pandas as pd
import pytest

from datapipeline import validate_and_clean


def make_df(rows):
    return pd.DataFrame(rows, columns=["date", "open", "high", "low", "close", "volume"])


def test_clean_data_passes_through_unchanged():
    df = make_df([
        ["2024-01-01", 100, 102, 99, 101, 1000],
        ["2024-01-02", 101, 103, 100, 102, 1100],
    ])
    cleaned, report = validate_and_clean(df)
    assert len(cleaned) == 2
    assert report.duplicate_dates_removed == 0
    assert report.negative_price_rows_removed == 0
    assert report.high_low_inconsistent_rows_removed == 0


def test_duplicate_dates_are_removed():
    df = make_df([
        ["2024-01-01", 100, 102, 99, 101, 1000],
        ["2024-01-01", 100, 102, 99, 101, 1000],  # exact duplicate
        ["2024-01-02", 101, 103, 100, 102, 1100],
    ])
    cleaned, report = validate_and_clean(df)
    assert len(cleaned) == 2
    assert report.duplicate_dates_removed == 1


def test_negative_price_rows_are_removed():
    df = make_df([
        ["2024-01-01", 100, 102, 99, 101, 1000],
        ["2024-01-02", -5, 103, 100, 102, 1100],  # invalid negative open
    ])
    cleaned, report = validate_and_clean(df)
    assert len(cleaned) == 1
    assert report.negative_price_rows_removed == 1


def test_high_lower_than_low_is_removed():
    df = make_df([
        ["2024-01-01", 100, 102, 99, 101, 1000],
        ["2024-01-02", 101, 95, 100, 102, 1100],  # high < low: invalid
    ])
    cleaned, report = validate_and_clean(df)
    assert len(cleaned) == 1
    assert report.high_low_inconsistent_rows_removed == 1


def test_close_outside_high_low_range_is_removed():
    df = make_df([
        ["2024-01-01", 100, 102, 99, 101, 1000],
        ["2024-01-02", 101, 103, 100, 150, 1100],  # close (150) above high (103): invalid
    ])
    cleaned, report = validate_and_clean(df)
    assert len(cleaned) == 1
    assert report.high_low_inconsistent_rows_removed == 1


def test_large_price_jump_is_flagged_but_not_removed():
    df = make_df([
        ["2024-01-01", 100, 102, 99, 100, 1000],
        ["2024-01-02", 100, 155, 99, 150, 1100],  # +50% day-over-day: flagged, not deleted
    ])
    cleaned, report = validate_and_clean(df, large_jump_threshold=0.20)
    assert len(cleaned) == 2  # both rows kept
    assert "2024-01-02" in report.large_price_jump_dates


def test_missing_required_column_raises_error():
    df = pd.DataFrame({"date": ["2024-01-01"], "open": [100]})  # missing high/low/close/volume
    with pytest.raises(ValueError):
        validate_and_clean(df)
