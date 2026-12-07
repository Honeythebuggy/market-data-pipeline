# Market Data Pipeline

A small data engineering pipeline that fetches, validates, cleans, and
stores daily OHLCV (open/high/low/close/volume) price data in a SQLite
database — built to show real data engineering practices, not just a
script that downloads a CSV.

## Why this project

Most personal finance projects stop at "download data with an API and
put it in a DataFrame." Real market data pipelines need to handle three
things that a one-off script usually skips:

1. **Validation** — real data feeds occasionally return duplicate rows,
   impossible values (a high lower than a low), or single-day price
   jumps large enough to suggest a data error rather than a real market
   move. This pipeline checks for all of these explicitly and reports
   what it found and fixed. It also checks required columns, date and
   numeric values, drops rows with missing required fields, and rejects
   malformed non-missing values.
2. **Persistent, queryable storage** — data is stored in a proper SQL
   database with a primary key on (symbol, date), not overwritten CSV
   files, so historical data accumulates safely over time.
3. **Idempotency and incremental updates** — running the pipeline twice
   on overlapping date ranges never creates duplicate rows, and a
   scheduled daily job only fetches the new data since the last run,
   not the entire history every time.

## Architecture

```
Fetcher.fetch()  -> raw OHLCV DataFrame
       |
validate_and_clean() -> cleaned DataFrame + ValidationReport
       |
upsert_prices()  -> SQLite (INSERT OR REPLACE on primary key)
```

`Fetcher` is an abstract interface with two implementations:
- `SyntheticFetcher` — generates reproducible synthetic OHLCV data via
  geometric Brownian motion, used throughout the test suite and
  examples so everything runs deterministically with no external
  dependency or API key.
- `YahooFinanceFetcher` — fetches real historical data via the
  `yfinance` package. This plugs into the exact same interface as the
  synthetic fetcher, so switching from demo data to real market data
  requires changing one line, nowhere else in the pipeline.

## Project structure

```
market-data-pipeline/
├── src/datapipeline/
│   ├── fetch.py      # Fetcher interface + Synthetic/YahooFinance implementations
│   ├── validate.py   # Data quality checks and cleaning
│   ├── storage.py    # SQLite schema, upsert, and query functions
│   └── pipeline.py   # DataPipeline: orchestrates fetch -> validate -> store
├── tests/
├── examples/
│   └── run_pipeline.py
├── pyproject.toml
└── README.md
```

## Installation

```bash
git clone https://github.com/Honeythebuggy/market-data-pipeline.git
cd market-data-pipeline
pip install -e ".[dev]"

# Optional: to use real Yahoo Finance data instead of synthetic data
pip install -e ".[live]"
```

## Usage

```python
from datapipeline import DataPipeline, SyntheticFetcher

pipeline = DataPipeline(fetcher=SyntheticFetcher(seed=42), db_path="prices.db")

result = pipeline.run("AAPL", start_date="2023-01-01", end_date="2023-12-31")
print(result.validation_report)

# On a later run, only fetch what's new since the last stored date
result = pipeline.run_incremental("AAPL", end_date="2024-06-01")
print(f"Skipped (already current): {result.skipped}, new rows: {result.rows_stored}")

prices = pipeline.query_prices("AAPL", start_date="2024-01-01", end_date="2024-06-01")
print(prices)

pipeline.close()
```

To use real market data instead of synthetic data, swap the fetcher:
```python
from datapipeline import DataPipeline, YahooFinanceFetcher

pipeline = DataPipeline(fetcher=YahooFinanceFetcher(), db_path="prices.db")
pipeline.run("AAPL", start_date="2023-01-01", end_date="2023-12-31")
```

Run the full example:
```bash
python examples/run_pipeline.py
```

## Results

Running the example pipeline against synthetic data for AAPL and MSFT
(260 trading days each, full year 2023):

```
=== First run: full backfill for AAPL and MSFT ===

AAPL:
  Rows fetched: 260
  Rows stored:  260
  (0 duplicates, 0 invalid prices, 0 high/low inconsistencies found)

MSFT:
  Rows fetched: 260
  Rows stored:  260
  (0 duplicates, 0 invalid prices, 0 high/low inconsistencies found)

=== Second run: incremental update (already current) ===
AAPL: skipped=True, rows_fetched=0

=== Third run: incremental update with a later end date ===
AAPL: skipped=False, rows_fetched=23, rows_stored=23
```

The incremental logic works as intended: the second run correctly
recognizes no new data is needed and skips the fetch entirely, while
the third run (extending the date range by about a month) fetches
**only** the 23 new trading days in the gap — not the full year again.

## A real bug this project's own tests caught

While building the `SyntheticFetcher`, the first version derived each
day's high/low purely from that day's close price. This silently
produced OHLC data where the **open** price (set to the previous day's
close) sometimes fell outside the day's high/low range — a real data
consistency bug. The `validate_and_clean()` test suite caught this
immediately: 11 of 23 generated rows failed the high/low consistency
check. The fix was to derive high/low from *both* the open and close
price for each day. This is included here deliberately, since catching
a real bug via your own tests — rather than claiming a project that
"just worked" — is a more honest and more useful thing to show.

## Testing

```bash
pytest tests/ -v
```

19 tests pass, covering:
- Every validation rule (duplicates, negative prices, high/low
  consistency, large price jump flagging) against hand-constructed
  "dirty" data with known problems
- Storage idempotency (re-running an upsert never creates duplicate rows)
- Correct replacement of existing rows when data is corrected
- Date-range and symbol filtering on queries
- Full pipeline runs, including incremental update logic (backfill,
  skip-when-current, and fetch-only-the-gap behavior)

## Known simplifications (and how to extend them)

- **SQLite, not PostgreSQL** — chosen so the project runs with zero
  setup for anyone who clones it. The schema and queries use standard
  SQL and would need only minor syntax changes to run against Postgres
  or MySQL in a production setting.
- **Daily OHLCV only** — extending to intraday data would mean adding a
  timestamp (not just a date) to the primary key.
- **No retry/backoff logic** for the live fetcher — a production
  pipeline would wrap `YahooFinanceFetcher.fetch()` with retries for
  transient network failures.

## Author

Haniyeh Bagheribonab — MSc Quantitative and Computational Methods, University of Milan
