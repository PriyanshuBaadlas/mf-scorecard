"""Database tables and helpers (SQLAlchemy Core).

The same code runs on PostgreSQL (Docker / Airflow) and SQLite (laptop runs
and tests). Works with SQLAlchemy 1.4 (the Airflow 2 image) and 2.x.
"""
import numpy as np
import pandas as pd
from sqlalchemy import (
    Boolean, Column, Date, DateTime, Float, Integer, MetaData, String, Table, create_engine, text,
)

metadata = MetaData()

schemes = Table(
    "mf_schemes", metadata,
    Column("scheme_code", Integer, primary_key=True, autoincrement=False),
    Column("scheme_name", String(300), nullable=False),
    Column("amc", String(200)),
    Column("category", String(100), nullable=False),
    Column("category_raw", String(200)),
    Column("plan_name", String(100)),
    Column("option_name", String(200)),
    Column("isin", String(20)),
    Column("is_benchmark", Boolean, nullable=False, default=False),
    Column("is_active", Boolean, nullable=False, default=True),
    Column("first_seen", Date),
    Column("last_seen", Date),
    # NAV history is stored without gaps up to this date (None: not back-filled yet).
    Column("history_to", Date),
)

nav = Table(
    "mf_nav", metadata,
    Column("scheme_code", Integer, primary_key=True, autoincrement=False),
    Column("nav_date", Date, primary_key=True),
    Column("nav", Float, nullable=False),
    Column("source", String(10), nullable=False),  # 'amfi' (daily file) or 'mfapi' (history)
)

METRIC_COLUMNS = [
    "ret_1y", "cagr_3y", "cagr_5y", "vol_3y", "sharpe_3y", "sortino_3y",
    "max_drawdown_3y", "beta_3y", "alpha_3y", "consistency_3y",
]

metrics = Table(
    "mf_metrics", metadata,
    Column("as_of_date", Date, primary_key=True),
    Column("scheme_code", Integer, primary_key=True, autoincrement=False),
    Column("category", String(100), nullable=False),
    Column("benchmark_code", Integer),
    Column("nav_date", Date),
    Column("nav", Float),
    *[Column(name, Float) for name in METRIC_COLUMNS],
    Column("eligible", Boolean, nullable=False),
    Column("score", Float),
    Column("rank_in_category", Integer),
    Column("category_size", Integer),
    Column("quartile", Integer),
    Column("beats_benchmark_3y", Boolean),
    Column("verdict", String(300)),
)

category_summary = Table(
    "mf_category_summary", metadata,
    Column("as_of_date", Date, primary_key=True),
    Column("category", String(100), primary_key=True),
    Column("benchmark_name", String(100)),
    Column("funds_scored", Integer),
    Column("median_cagr_3y", Float),
    Column("median_sharpe_3y", Float),
    Column("median_max_drawdown_3y", Float),
    Column("benchmark_cagr_3y", Float),
    Column("benchmark_sharpe_3y", Float),
    Column("benchmark_max_drawdown_3y", Float),
    Column("share_beating_benchmark_3y", Float),
)

# One readable row per scored fund for the newest date; rebuilt every run (for Metabase).
scorecard_latest = Table(
    "mf_scorecard_latest", metadata,
    Column("as_of_date", Date),
    Column("category", String(100)),
    Column("rank_in_category", Integer),
    Column("category_size", Integer),
    Column("quartile", Integer),
    Column("score", Float),
    Column("scheme_code", Integer, primary_key=True, autoincrement=False),
    Column("scheme_name", String(300)),
    Column("amc", String(200)),
    Column("benchmark_name", String(100)),
    *[Column(name, Float) for name in METRIC_COLUMNS],
    Column("benchmark_cagr_3y", Float),
    Column("beats_benchmark_3y", Boolean),
    Column("verdict", String(300)),
)

quality_log = Table(
    "mf_quality_log", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("checked_at", DateTime, nullable=False),
    Column("check_name", String(100), nullable=False),
    Column("status", String(10), nullable=False),  # pass / warn / fail
    Column("detail", String(1000)),
)


def get_engine(url):
    return create_engine(url)


def create_tables(engine):
    metadata.create_all(engine)


def _insert_for(conn):
    name = conn.dialect.name
    if name == "postgresql":
        from sqlalchemy.dialects.postgresql import insert
    elif name == "sqlite":
        from sqlalchemy.dialects.sqlite import insert
    else:
        raise ValueError(f"Unsupported database: {name}")
    return insert


def upsert(conn, table, rows, keys, chunk_size=5000):
    """Insert rows (list of dicts); rows whose keys already exist are updated."""
    if not rows:
        return 0
    insert = _insert_for(conn)
    for start in range(0, len(rows), chunk_size):
        chunk = rows[start:start + chunk_size]
        statement = insert(table)
        update = {column: statement.excluded[column] for column in chunk[0] if column not in keys}
        if update:
            statement = statement.on_conflict_do_update(index_elements=keys, set_=update)
        else:
            statement = statement.on_conflict_do_nothing(index_elements=keys)
        conn.execute(statement, chunk)
    return len(rows)


DATE_COLUMNS = {"nav_date", "as_of_date", "first_seen", "last_seen", "history_to", "max_date"}


def read_frame(conn, sql, params=None):
    """Run a SELECT and return a DataFrame (avoids pandas/SQLAlchemy version coupling).

    Date columns come back as datetime.date (or NaT) on every database; SQLite
    would otherwise return them as text.
    """
    result = conn.execute(text(sql), params or {})
    frame = pd.DataFrame(result.fetchall(), columns=list(result.keys()))
    for column in DATE_COLUMNS.intersection(frame.columns):
        frame[column] = pd.to_datetime(frame[column]).dt.date
    return frame


def records(frame):
    """DataFrame -> list of dicts with plain Python values (NaN -> None) for the database."""
    clean = frame.astype(object).where(pd.notna(frame), None)
    out = []
    for row in clean.to_dict("records"):
        out.append({key: _plain(value) for key, value in row.items()})
    return out


def _plain(value):
    if value is None:
        return None
    if isinstance(value, (pd.Timestamp, np.datetime64)):
        return pd.Timestamp(value).to_pydatetime()
    if hasattr(value, "item") and not isinstance(value, (str, bytes)):
        try:
            return value.item()
        except (ValueError, AttributeError):
            return value
    return value
