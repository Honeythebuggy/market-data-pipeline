"""
Tests for DataPipeline, using SyntheticFetcher so tests are fully
deterministic and require no network access.
"""

import os

import pytest

from datapipeline import DataPipeline, SyntheticFetcher, query_prices


@pytest.fixture
def pipeline(tmp_path):
    db_path = str(tmp_path / "test_prices.db")
    pipe = DataPipeline(fetcher=SyntheticFetcher(seed=1), db_path=db_path)
    yield pipe
    pipe.close()


def test_run_fetches_validates_and_stores_data(pipeline):
    result = pipeline.run("TEST", "2024-01-01", "2024-01-31")

    assert result.rows_fetched > 0
    assert result.rows_stored == result.rows_fetched
    assert result.symbol == "TEST"


def test_run_is_idempotent_on_rerun(pipeline):
    pipeline.run("TEST", "2024-01-01", "2024-01-31")
    first_count = len(query_prices(pipeline._conn, "TEST"))

    pipeline.run("TEST", "2024-01-01", "2024-01-31")  # run the exact same range again
    second_count = len(query_prices(pipeline._conn, "TEST"))

    assert first_count == second_count  # no duplicate rows from re-running


def test_incremental_run_backfills_when_no_data_exists(pipeline):
    result = pipeline.run_incremental("TEST", "2024-01-31")
    assert result.skipped is False
    assert result.rows_stored > 0


def test_incremental_run_only_fetches_new_data_on_second_call(pipeline):
    pipeline.run("TEST", "2024-01-01", "2024-01-15")

    result = pipeline.run_incremental("TEST", "2024-01-31")

    # Should only have fetched the gap (roughly Jan 16 - Jan 31), not the whole year
    assert result.skipped is False
    assert result.rows_fetched < 20  # much less than a full backfill would produce


def test_incremental_run_skips_when_already_up_to_date(pipeline):
    pipeline.run("TEST", "2024-01-01", "2024-01-31")

    result = pipeline.run_incremental("TEST", "2024-01-31")

    assert result.skipped is True
    assert result.rows_stored == 0


def test_incremental_skip_does_not_call_fetcher(pipeline, monkeypatch):
    pipeline.run("TEST", "2024-01-01", "2024-01-31")

    def unexpected_fetch(*args, **kwargs):
        raise AssertionError("skip should not call the fetcher")

    monkeypatch.setattr(pipeline.fetcher, "fetch", unexpected_fetch)

    result = pipeline.run_incremental("TEST", "2024-01-31")

    assert result.skipped is True
    assert result.rows_fetched == 0


def test_pipeline_public_query_method(pipeline):
    pipeline.run("TEST", "2024-01-01", "2024-01-31")

    result = pipeline.query_prices(
        "TEST",
        start_date="2024-01-02",
        end_date="2024-01-03",
    )

    assert len(result) == 2
