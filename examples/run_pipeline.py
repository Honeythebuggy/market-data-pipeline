"""
Demonstrates a full pipeline run: fetch synthetic data, validate and
clean it, store it in SQLite, then run again incrementally to show that
the second run only fetches the new gap rather than the whole history.

Run with: python examples/run_pipeline.py
"""

from pathlib import Path

from datapipeline import DataPipeline, SyntheticFetcher


def main():
    db_path = Path(__file__).resolve().parent / "prices.db"
    db_path.unlink(missing_ok=True)

    with DataPipeline(fetcher=SyntheticFetcher(seed=42), db_path=str(db_path)) as pipeline:
        print("=== First run: full backfill for AAPL and MSFT ===")
        for symbol in ["AAPL", "MSFT"]:
            result = pipeline.run(symbol, "2023-01-01", "2023-12-31")
            print(f"\n{symbol}:")
            print(f"  Rows fetched: {result.rows_fetched}")
            print(f"  Rows stored:  {result.rows_stored}")
            print(f"  {result.validation_report}")

        print("\n=== Second run: incremental update (should skip, already current) ===")
        result = pipeline.run_incremental("AAPL", "2023-12-29")
        print(f"AAPL: skipped={result.skipped}, rows_fetched={result.rows_fetched}")

        print("\n=== Third run: incremental update with a later end date (fetches only the new gap) ===")
        result = pipeline.run_incremental("AAPL", "2024-01-31")
        print(f"AAPL: skipped={result.skipped}, rows_fetched={result.rows_fetched}, rows_stored={result.rows_stored}")

        print("\n=== Querying stored data ===")
        df = pipeline.query_prices("AAPL", start_date="2024-01-01", end_date="2024-01-10")
        print(df.to_string(index=False))


if __name__ == "__main__":
    main()
