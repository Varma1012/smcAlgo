import sqlite3
import pandas as pd
from datetime import datetime
import logging
from threading import Lock

logger = logging.getLogger("DatabaseManager")

class DatabaseManager:
    """
    Thread-safe SQLite Manager.
    Every DB operation opens its own sqlite3 connection
    (because sqlite connections are NOT thread-safe).
    """

    def __init__(self, db_path="market_data.db"):
        self.db_path = db_path
        self.lock = Lock()
        self._create_table()

    # ------------------------------
    # INTERNAL HELPERS
    # ------------------------------

    def _get_conn(self):
        """Opens a NEW connection for each thread-safe operation."""
        conn = sqlite3.connect(
            self.db_path,
            detect_types=sqlite3.PARSE_DECLTYPES,
            check_same_thread=False       # 🔥 KEY FIX: Allows access from any thread
        )
        conn.row_factory = sqlite3.Row
        return conn

    def _create_table(self):
        with self._get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ohlc_5m_data (
                    timestamp TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    open REAL,
                    high REAL,
                    low REAL,
                    close REAL,
                    volume_tpop REAL,
                    PRIMARY KEY (timestamp, symbol)
                );
            """)
            conn.commit()
        logger.info("Table ohlc_5m_data checked/created.")

    # ------------------------------
    # PUBLIC API
    # ------------------------------

    def get_last_timestamp(self, symbol: str) -> datetime | None:
        with self._get_conn() as conn:
            res = conn.execute("""
                SELECT MAX(timestamp)
                FROM ohlc_5m_data
                WHERE symbol = ?
            """, (symbol,)).fetchone()

        if res and res[0]:
            dt = pd.to_datetime(res[0])
            if getattr(dt, "tzinfo", None):
                dt = dt.tz_convert(None) if hasattr(dt, "tz_convert") else dt.tz_localize(None)
            return dt.to_pydatetime() if hasattr(dt, "to_pydatetime") else dt
        return None

    def get_oldest_timestamp(self, symbol):
        with self._get_conn() as conn:
            res = conn.execute("""
                SELECT MIN(timestamp)
                FROM ohlc_5m_data
                WHERE symbol = ?
            """, (symbol,)).fetchone()

        return res[0] if res and res[0] else None

    def store_data(self, df: pd.DataFrame, symbol: str):
        if df.empty:
            return True

        try:
            df["datetime"] = pd.to_datetime(df["datetime"], errors="coerce")
            df = df.dropna(subset=["datetime"]).drop_duplicates(subset=["datetime"])

            rows = []
            for _, row in df.iterrows():
                rows.append((
                    row["datetime"].strftime("%Y-%m-%d %H:%M:%S"),
                    symbol,
                    row.get("open"),
                    row.get("high"),
                    row.get("low"),
                    row.get("close"),
                    row.get("volume_tpop")
                ))

            with self.lock:   # 🔥 ensures no concurrent writes
                with self._get_conn() as conn:
                    conn.executemany("""
                        INSERT OR IGNORE INTO ohlc_5m_data
                        (timestamp, symbol, open, high, low, close, volume_tpop)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                    """, rows)
                    conn.commit()

            logger.info(f"Stored {len(rows)} rows for {symbol}.")
            return True

        except Exception as e:
            logger.error(f"Error storing data for {symbol}: {e}", exc_info=True)
            return False

    def get_all_data(self, symbol: str) -> pd.DataFrame:
        try:
            with self._get_conn() as conn:
                df = pd.read_sql("""
                    SELECT *
                    FROM ohlc_5m_data
                    WHERE symbol = ?
                    ORDER BY timestamp ASC
                """, conn, params=(symbol,), parse_dates=["timestamp"])

            df.set_index("timestamp", inplace=True)
            df.drop(columns=["symbol"], inplace=True)
            return df

        except Exception as e:
            logger.error(f"Error retrieving data for {symbol}: {e}")
            return pd.DataFrame()

    def close(self):
        # Nothing to close — connections are per-operation.
        logger.info("DatabaseManager shutdown complete (no long-lived connections).")
