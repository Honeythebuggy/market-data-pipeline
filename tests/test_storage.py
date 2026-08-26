"""
Tests for the SQLite storage layer, using a fresh in-memory database
for every test so tests never interfere with each other or leave files
behind.
"""

import sqlite3

import pandas as pd
import pytest

from datapipeline import create_schema, get_latest_stored_date, query_prices, upsert_prices


@pytest.fixture
def conn():
    connection = sqlite3.connect(":memory:")
    create_schema(connection)
    yield connection
    connection.close()


def sample_df():
    return pd.DataFrame({
        "date": pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-03"]),
        "open": [100.0, 101.0, 102.0],
        "high": [102.0, 103.0, 104.0],
        "low": [99.0, 100.0, 101.0],
        "close": [101.0, 102.0, 103.0],
        "volume": [1000, 1100, 1200],
    })


def test_upsert_then_query_returns_same_data(conn):
    rows_written = upsert_prices(conn, "TEST", sample_df())
    assert rows_written == 3

    result = query_prices(conn, "TEST")
    assert len(result) == 3
    assert list(result["close"]) == [101.0, 102.0, 103.0]


def test_upsert_is_idempotent_no_duplicate_rows_on_rerun(conn):
    upsert_prices(conn, "TEST", sample_df())
    upsert_prices(conn, "TEST", sample_df())  # run again with the exact same data

    result = query_prices(conn, "TEST")
    assert len(result) == 3  # still 3 rows, not 6


def test_upsert_replaces_existing_row_for_same_date(conn):
    upsert_prices(conn, "TEST", sample_df())

    corrected = sample_df()
    corrected.loc[0, "close"] = 999.0  # correct a bad value for 2024-01-01

    upsert_prices(conn, "TEST", corrected)
    result = query_prices(conn, "TEST")

    assert len(result) == 3  # no new row created
    first_row = result[result["date"] == "2024-01-01"]
    assert first_row["close"].iloc[0] == 999.0  # value was updated, not duplicated


def test_query_respects_date_range_filters(conn):
    upsert_prices(conn, "TEST", sample_df())
    result = query_prices(conn, "TEST", start_date="2024-01-02", end_date="2024-01-02")
    assert len(result) == 1
    assert result["date"].iloc[0] == pd.Timestamp("2024-01-02")


def test_query_only_returns_requested_symbol(conn):
    upsert_prices(conn, "AAA", sample_df())
    upsert_prices(conn, "BBB", sample_df())

    result = query_prices(conn, "AAA")
    assert (result["symbol"] == "AAA").all()
    assert len(result) == 3


def test_get_latest_stored_date_returns_none_when_empty(conn):
    assert get_latest_stored_date(conn, "TEST") is None


def test_get_latest_stored_date_returns_max_date(conn):
    upsert_prices(conn, "TEST", sample_df())
    assert get_latest_stored_date(conn, "TEST") == "2024-01-03"
