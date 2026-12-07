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
    with pytest.raises(ValueError, match="missing required columns"):
        validate_and_clean(df)


def test_non_dataframe_input_raises_type_error():
    with pytest.raises(TypeError, match="pandas DataFrame"):
        validate_and_clean([["2024-01-01", 100, 102, 99, 101, 1000]])


def test_duplicate_column_names_raise_error():
    df = pd.DataFrame(
        [["2024-01-01", 100, 102, 99, 101, 1000, 1000]],
        columns=["date", "open", "high", "low", "close", "volume", "volume"],
    )

    with pytest.raises(ValueError, match="duplicate columns"):
        validate_and_clean(df)


def test_invalid_date_raises_error():
    df = make_df([["not-a-date", 100, 102, 99, 101, 1000]])

    with pytest.raises(ValueError, match="invalid dates"):
        validate_and_clean(df)


def test_non_numeric_price_raises_error():
    df = make_df([["2024-01-01", "unknown", 102, 99, 101, 1000]])

    with pytest.raises(ValueError, match="non-numeric values in 'open'"):
        validate_and_clean(df)


def test_non_finite_numeric_value_raises_error():
    df = make_df([["2024-01-01", float("inf"), 102, 99, 101, 1000]])

    with pytest.raises(ValueError, match="non-finite values in 'open'"):
        validate_and_clean(df)


def test_rows_with_missing_required_values_are_removed_and_reported():
    df = make_df([
        ["2024-01-01", 100, None, 99, 101, 1000],
        ["2024-01-02", 101, 103, 100, 102, 1100],
    ])

    cleaned, report = validate_and_clean(df)

    assert len(cleaned) == 1
    assert cleaned["date"].iloc[0] == pd.Timestamp("2024-01-02")
    assert report.missing_data_rows_removed == 1
    assert report.rows_in == 2
    assert report.rows_out == 1


def test_row_with_missing_date_is_removed_and_reported():
    df = make_df([
        [None, 100, 102, 99, 101, 1000],
        ["2024-01-02", 101, 103, 100, 102, 1100],
    ])

    cleaned, report = validate_and_clean(df)

    assert len(cleaned) == 1
    assert report.missing_data_rows_removed == 1


def test_non_integer_volume_raises_error():
    df = make_df([["2024-01-01", 100, 102, 99, 101, 1000.5]])

    with pytest.raises(ValueError, match="non-integer values in 'volume'"):
        validate_and_clean(df)
