"""
MySQL database helpers for storing and retrieving historical candle data.

Tables used:
  stock_data      — OHLCV candles keyed by (instrument_token, timestamp)
  fetch_log       — tracks which (symbol, exchange, interval, from_date, to_date)
                    queries have been fetched; used for exact-range duplicate detection
  watched_symbols — symbols to poll every second during market hours
  tick_data       — 1-second real-time snapshots captured during market hours
"""

from __future__ import annotations

import os
import sys
import queue
import threading
import logging
from datetime import datetime
from urllib.parse import urlparse
from contextlib import contextmanager

import pandas as pd
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

ENV_FILE = os.path.join(os.path.dirname(__file__), ".env")

try:
    import pymysql
    import pymysql.cursors
except ImportError:
    logger.error(
        "PyMySQL is not installed.\n"
        "Run: pip install pymysql"
    )
    sys.exit(1)


_DB_POOL = None
_POOL_LOCK = threading.Lock()

def _create_new_connection():
    load_dotenv(dotenv_path=ENV_FILE)
    url = os.getenv("MYSQL_URL", "")
    if not url:
        sys.exit("ERROR: MYSQL_URL not set in .env file.")

    parsed   = urlparse(url)
    host     = parsed.hostname
    port     = parsed.port or 3306
    user     = parsed.username
    password = parsed.password
    database = parsed.path.lstrip("/")

    try:
        conn = pymysql.connect(
            host=host, port=port, user=user,
            password=password, database=database,
            connect_timeout=10,
            cursorclass=pymysql.cursors.DictCursor,
        )
        return conn
    except Exception as exc:
        logger.error(f"Unexpected error connecting to MySQL: {exc}")
        return None

def _init_pool(pool_size=10):
    global _DB_POOL
    with _POOL_LOCK:
        if _DB_POOL is None:
            _DB_POOL = queue.Queue(maxsize=pool_size)
            for _ in range(pool_size):
                conn = _create_new_connection()
                # we put None if connection failed so we can retry on fetch
                _DB_POOL.put(conn)

@contextmanager
def get_db_connection():
    """Provides a thread-safe connection from the pool."""
    if _DB_POOL is None:
        _init_pool()

    conn = None
    try:
        conn = _DB_POOL.get(block=True, timeout=5)
        # Verify connection alive or create a new one if previously failed
        if conn is None:
            conn = _create_new_connection()
        elif hasattr(conn, 'ping'):
            conn.ping(reconnect=True)
            
        yield conn
    except queue.Empty:
        logger.error("Connection pool timeout, no free connection.")
        yield None
    except Exception as exc:
        logger.error(f"Error in get_db_connection: {exc}")
        yield None
    finally:
        # Return connection back to the pool
        if _DB_POOL is not None:
             try:
                 _DB_POOL.put(conn, block=False)
             except queue.Full:
                 if conn:
                     conn.close()


_CREATE_FETCH_LOG_SQL = """
CREATE TABLE IF NOT EXISTS fetch_log (
    symbol        VARCHAR(50)  NOT NULL,
    exchange      VARCHAR(20)  NOT NULL,
    interval_type VARCHAR(20)  NOT NULL,
    from_date     DATE         NOT NULL,
    to_date       DATE         NOT NULL,
    fetched_at    DATETIME     DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (symbol, exchange, interval_type, from_date, to_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
"""


def ensure_table() -> None:
    """Verify stock_data is accessible and create fetch_log if needed."""
    try:
        with get_db_connection() as conn:
            if not conn:
                return
            cursor = conn.cursor()
            cursor.execute("SELECT 1 FROM stock_data LIMIT 1")
            cursor.execute(_CREATE_FETCH_LOG_SQL)
            conn.commit()
            cursor.close()
    except Exception as exc:
        logger.error(f"ensure_table: {exc}")


def data_exists(
    symbol: str,
    exchange: str,
    interval: str,
    from_dt: datetime,
    to_dt: datetime,
) -> bool:
    """Check if query is already fetched."""
    try:
        with get_db_connection() as conn:
            if not conn:
                return False
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT COUNT(*) AS cnt FROM fetch_log
                 WHERE symbol        = %s
                   AND exchange      = %s
                   AND interval_type = %s
                   AND from_date     <= %s
                   AND to_date       >= %s
                """,
                (
                    symbol.upper(),
                    exchange.upper(),
                    interval,
                    from_dt.date(),
                    to_dt.date(),
                ),
            )
            row = cursor.fetchone()
            cursor.close()
            return int(row["cnt"]) > 0
    except Exception as exc:
        logger.error(f"data_exists: {exc}")
        return False


def save_to_db(
    df: pd.DataFrame,
    symbol: str,
    instrument_token: int,
    exchange: str,
    interval: str,
    from_dt: datetime,
    to_dt: datetime,
) -> int:
    """Insert candles into stock_data and log the query in fetch_log."""
    if df.empty:
        return 0

    rows_inserted = 0
    try:
        with get_db_connection() as conn:
            if not conn:
                return 0
            cursor = conn.cursor()
            for ts, row in df.iterrows():
                cursor.execute(
                    """
                    INSERT IGNORE INTO stock_data
                        (instrument_token, symbol, timestamp, open, high, low, close, volume)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        instrument_token,
                        symbol.upper(),
                        ts.to_pydatetime(),
                        float(row["open"]),
                        float(row["high"]),
                        float(row["low"]),
                        float(row["close"]),
                        int(row["volume"]),
                    ),
                )
                rows_inserted += cursor.rowcount

            cursor.execute(
                """
                INSERT IGNORE INTO fetch_log
                    (symbol, exchange, interval_type, from_date, to_date)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (
                    symbol.upper(),
                    exchange.upper(),
                    interval,
                    from_dt.date(),
                    to_dt.date(),
                ),
            )
            conn.commit()
            cursor.close()
    except Exception as exc:
        logger.error(f"save_to_db: {exc}")
    
    return rows_inserted


# ---------------------------------------------------------------------------
# Real-time tick tables
# ---------------------------------------------------------------------------

_CREATE_WATCHED_SYMBOLS_SQL = """
CREATE TABLE IF NOT EXISTS watched_symbols (
    symbol    VARCHAR(50) NOT NULL,
    exchange  VARCHAR(20) NOT NULL DEFAULT 'NSE',
    added_at  DATETIME    DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (symbol, exchange)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
"""


def ensure_tick_tables() -> None:
    """Create watched_symbols table if it does not exist."""
    try:
        with get_db_connection() as conn:
            if not conn:
                return
            cursor = conn.cursor()
            cursor.execute(_CREATE_WATCHED_SYMBOLS_SQL)
            conn.commit()
            cursor.close()
    except Exception as exc:
        logger.error(f"ensure_tick_tables: {exc}")


def get_watched_symbols() -> list[dict]:
    """Return all rows from watched_symbols as a list of dicts."""
    try:
        with get_db_connection() as conn:
            if not conn:
                return []
            cursor = conn.cursor()
            cursor.execute("SELECT symbol, exchange, added_at FROM watched_symbols ORDER BY added_at")
            rows = cursor.fetchall()
            cursor.close()
            return [
                {
                    "symbol":   row["symbol"],
                    "exchange": row["exchange"],
                    "added_at": row["added_at"].isoformat() if row["added_at"] else None,
                }
                for row in rows
            ]
    except Exception as exc:
        logger.error(f"get_watched_symbols: {exc}")
        return []


def add_watched_symbol(symbol: str, exchange: str = "NSE") -> bool:
    """Insert a symbol into watched_symbols."""
    try:
        with get_db_connection() as conn:
            if not conn:
                return False
            cursor = conn.cursor()
            cursor.execute(
                "INSERT IGNORE INTO watched_symbols (symbol, exchange) VALUES (%s, %s)",
                (symbol.upper(), exchange.upper()),
            )
            inserted = cursor.rowcount > 0
            conn.commit()
            cursor.close()
            return inserted
    except Exception as exc:
        logger.error(f"add_watched_symbol: {exc}")
        return False


def remove_watched_symbol(symbol: str, exchange: str = "NSE") -> bool:
    """Delete a symbol from watched_symbols."""
    try:
        with get_db_connection() as conn:
            if not conn:
                return False
            cursor = conn.cursor()
            cursor.execute(
                "DELETE FROM watched_symbols WHERE symbol = %s AND exchange = %s",
                (symbol.upper(), exchange.upper()),
            )
            deleted = cursor.rowcount > 0
            conn.commit()
            cursor.close()
            return deleted
    except Exception as exc:
        logger.error(f"remove_watched_symbol: {exc}")
        return False


def save_ticks(ticks: list[dict]) -> int:
    """Bulk-insert real-time 1-second tick snapshots into stock_data"""
    if not ticks:
        return 0

    rows_inserted = 0
    try:
        with get_db_connection() as conn:
            if not conn:
                return 0
            cursor = conn.cursor()
            for t in ticks:
                cursor.execute(
                    """
                    INSERT IGNORE INTO stock_data
                        (instrument_token, symbol, timestamp, open, high, low, close, volume)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        int(t["instrument_token"]),
                        t["symbol"].upper(),
                        t["captured_at"],
                        float(t["open"])  if t.get("open")  is not None else float(t["last_price"]),
                        float(t["high"])  if t.get("high")  is not None else float(t["last_price"]),
                        float(t["low"])   if t.get("low")   is not None else float(t["last_price"]),
                        float(t["last_price"]),
                        int(t.get("volume") or 0),
                    ),
                )
                rows_inserted += cursor.rowcount

            conn.commit()
            cursor.close()
    except Exception as exc:
        logger.error(f"save_ticks: {exc}")

    return rows_inserted
