"""
Storage layer for cleaned OHLCV price data, backed by SQLite.

Raw SQL is used deliberately here rather than an ORM: for a project
whose purpose is to demonstrate data engineering fundamentals, writing
the schema and queries directly shows the underlying SQL competency
that an ORM would otherwise hide. SQLite is used because it requires no
separate server process, making the project runnable by anyone who
clones it with zero setup — the same schema and queries would work
against PostgreSQL or MySQL with only minor syntax changes.
"""

import sqlite3
from typing import Optional

import pandas as pd

SCHEMA = """
CREATE TABLE IF NOT EXISTS prices (
    symbol TEXT NOT NULL,
    date   TEXT NOT NULL,
    open   REAL NOT NULL,
    high   REAL NOT NULL,
    low    REAL NOT NULL,
    close  REAL NOT NULL,
    volume INTEGER NOT NULL,
    PRIMARY KEY (symbol, date)
);
"""


def create_schema(conn: sqlite3.Connection) -> None:
    """Creates the prices table if it doesn't already exist."""
    conn.execute(SCHEMA)
    conn.commit()


def upsert_prices(conn: sqlite3.Connection, symbol: str, df: pd.DataFrame) -> int:
    """
    Inserts cleaned price rows for a symbol, replacing any existing row
    for the same (symbol, date). This makes the pipeline idempotent:
    running it twice on overlapping date ranges never creates duplicate
    rows, since (symbol, date) is the primary key and INSERT OR REPLACE
    overwrites rather than duplicates a matching row.

    Returns the number of rows written.
    """
    rows = [
        (
            symbol,
            row["date"].strftime("%Y-%m-%d") if hasattr(row["date"], "strftime") else str(row["date"]),
            float(row["open"]),
            float(row["high"]),
            float(row["low"]),
            float(row["close"]),
            int(row["volume"]),
        )
        for _, row in df.iterrows()
    ]
    conn.executemany(
        """
        INSERT OR REPLACE INTO prices (symbol, date, open, high, low, close, volume)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )
    conn.commit()
    return len(rows)


def query_prices(
    conn: sqlite3.Connection,
    symbol: str,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> pd.DataFrame:
    """Returns stored price rows for a symbol, optionally bounded by date range."""
    query = "SELECT symbol, date, open, high, low, close, volume FROM prices WHERE symbol = ?"
    params: list = [symbol]

    if start_date is not None:
        query += " AND date >= ?"
        params.append(start_date)
    if end_date is not None:
        query += " AND date <= ?"
        params.append(end_date)

    query += " ORDER BY date"
    df = pd.read_sql_query(query, conn, params=params, parse_dates=["date"])
    return df


def get_latest_stored_date(conn: sqlite3.Connection, symbol: str) -> Optional[str]:
    """
    Returns the most recent date already stored for a symbol, or None if
    no data exists yet. Used to support incremental fetching — only
    request new data since the last stored date, rather than re-fetching
    the full history every time the pipeline runs.
    """
    cursor = conn.execute(
        "SELECT MAX(date) FROM prices WHERE symbol = ?", (symbol,)
    )
    result = cursor.fetchone()[0]
    return result
