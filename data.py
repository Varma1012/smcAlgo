# data.py
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from threading import Thread, Event
from concurrent.futures import ThreadPoolExecutor
from typing import Optional, Set, Callable, Tuple

import pandas as pd
import pytz

# Import connection helpers (your connection.py)
from connection import start_websocket  # must be in same package / path

logger = logging.getLogger("data")
logger.setLevel(logging.INFO)

# -------------------------
# Constants
# -------------------------
BASE_INTERVAL = "5minute"
TARGET_SYMBOL = "NIFTY"

NIFTY50_STOCKS = [
    "TECHMAH","EICMOT","WIPRO","BAAUTO","INFTEC","BHAINF","HCLTEC","HDFBAN","KOTMAH","LTINFO",
    "SHRTRA","AXIBAN","INDBA","TCS","ASIPAI","ZOMLIM","HERHON","ICIBAN","HINDAL","STABAN",
    "CIPLA","MARUTI","ADAPOR","HINLEV","DRREDD","BHAAIR","LARTOU","ADAENT","HDFSTA","SUNPHA",
    "ONGC","DIVLAB","BAFINS","JIOFIN","NTPC","SBILIF","TITIND","BAJFI","TATMOT","ULTCEM",
    "NESIND","RELIND","TATGLO","GRASIM","ITC","TATSTE","POWGRI","COALIN","MAHMAH","JSWSTE"
]

TIMEFRAME_CONFIG = {
    "5minute": {"period": "12weeks"},  # for initial historical fetch
    "15minute": {"period": "4months"},
    "45minute": {"period": "4months"},
    "1day": {"period": "4months"},
}

# -------------------------
# Utilities
# -------------------------
IST = pytz.timezone("Asia/Kolkata")
UTC = pytz.utc

def _now_utc() -> datetime:
    return datetime.utcnow()


def _to_iso_z(dt: datetime) -> str:
    """
    Convert datetime to ISO 8601 Z format.
    If dt is naive -> assume UTC (do NOT assume IST).
    """

    # If timestamp is naive → treat as UTC
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)

    dt_utc = dt.astimezone(timezone.utc)
    return dt_utc.strftime("%Y-%m-%dT%H:%M:%S.%fZ")[:-3]


def ts_exists(ts, existing_set, delta_seconds=1):
    return any(abs((ts - e).total_seconds()) < delta_seconds for e in existing_set)


def safe_to_naive_datetime(val) -> Optional[datetime]:
    """Convert various timestamp values to timezone-naive datetime, or None."""
    try:
        ts = pd.to_datetime(val, errors="coerce")
        if pd.isna(ts):
            return None
        # return timezone-naive
        if getattr(ts, "tzinfo", None) or getattr(ts, "tz", None):
            return ts.tz_convert(None).to_pydatetime() if hasattr(ts, "tz_convert") else ts.tz_localize(None).to_pydatetime()
        return ts.to_pydatetime()
    except Exception:
        return None


def get_existing_timestamps_db(db_mgr, symbol: str, round_to_minute: bool = True, cache: dict = None) -> set:
    """
    Return a set of UTC datetime objects that already exist in DB for the symbol.
    
    - Rounds timestamps to minute precision by default.
    - Handles index or columns ('timestamp'/'datetime') in DataFrame.
    - Optionally uses a cache dict to avoid repeated DB queries.
    """
    cache_key = f"{symbol}_timestamps"
    if cache is not None and cache_key in cache:
        return cache[cache_key]

    ts_set = set()

    # Helper to normalize / round / convert to UTC
    def normalize_dt(dt):
        if not dt:
            return None
        dt = safe_to_naive_datetime(dt)  # Keep your helper to convert to datetime
        if dt is None:
            return None
        if round_to_minute:
            dt = dt.replace(second=0, microsecond=0)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=pd.Timestamp.utcnow().tzinfo)  # naive -> assume UTC
        else:
            dt = dt.tz_convert("UTC")
        return dt

    # 1) Direct DB helper
    try:
        if hasattr(db_mgr, "get_existing_timestamps"):
            res = db_mgr.get_existing_timestamps(symbol)
            if res:
                if isinstance(res, (list, pd.Series)):
                    ts_set.update(filter(None, (normalize_dt(r) for r in res)))
                else:
                    dt = normalize_dt(res)
                    if dt:
                        ts_set.add(dt)
                if ts_set:
                    if cache is not None:
                        cache[cache_key] = ts_set
                    return ts_set
    except Exception:
        logger.debug("db_mgr.get_existing_timestamps failed", exc_info=True)

    # 2) get_all_data fallback
    try:
        if hasattr(db_mgr, "get_all_data"):
            df = db_mgr.get_all_data(symbol)
            if isinstance(df, pd.DataFrame) and not df.empty:
                # Prioritize index
                if isinstance(df.index, pd.DatetimeIndex):
                    ts_set.update(filter(None, (normalize_dt(d) for d in df.index)))
                # Then check common columns
                for col in ("datetime", "timestamp"):
                    if col in df.columns:
                        ts_set.update(filter(None, (normalize_dt(d) for d in pd.to_datetime(df[col], errors='coerce'))))
                if ts_set:
                    if cache is not None:
                        cache[cache_key] = ts_set
                    return ts_set
    except Exception:
        logger.debug("db_mgr.get_all_data fallback failed", exc_info=True)

    # 3) Direct SQL introspection (SQLite-style)
    for attr in ('conn', 'connection', '_conn', '_connection', 'db'):
        conn = getattr(db_mgr, attr, None)
        if conn is None:
            continue
        try:
            cur = conn.cursor()
            try:
                cur.execute("SELECT timestamp FROM ohlc_5m_data WHERE symbol = ?", (symbol,))
            except Exception:
                try:
                    cur.execute("SELECT timestamp FROM ohlc_5m_data")
                except Exception:
                    continue
            rows = cur.fetchall()
            ts_set.update(filter(None, (normalize_dt(r[0]) for r in rows if r)))
            if ts_set:
                if cache is not None:
                    cache[cache_key] = ts_set
                return ts_set
        except Exception:
            continue

    if cache is not None:
        cache[cache_key] = ts_set
    return ts_set



# -------------------------
# MarketData (Breeze wrapper)
# -------------------------

class MarketData:
    """
    MarketData wraps BreezeConnect calls and provides:
      - cached historical fetch
      - NIFTY50 TPOP aggregation
    NOTE: This class no longer provides a live 'latest candle' via REST.
    Use the websocket CandleBuilder + CandleStreamSaver for live candles.
    """
    def __init__(self, breeze_client, max_workers: int = 10):
        self.breeze = breeze_client
        self.history_cache = {}  # cache_key -> (df, ts)
        self.executor = ThreadPoolExecutor(max_workers=max_workers)
        self._stop_flag = False

    def stop_all(self):
        self._stop_flag = True
        try:
            self.executor.shutdown(wait=False)
        except Exception:
            pass

    def is_market_closed(self) -> bool:
        now = datetime.utcnow()  # no local timezone
        open_utc  = now.replace(hour=3, minute=45, second=0, microsecond=0)   # 9:15 IST
        close_utc = now.replace(hour=10, minute=0,  second=0, microsecond=0)  # 15:30 IST
        
        return not (open_utc <= now <= close_utc)

    def get_from_date(self, interval: str) -> str:
        now = _now_utc()
        cfg = TIMEFRAME_CONFIG.get(interval, {})
        period = cfg.get("period", "2weeks")
        if period.endswith("weeks"):
            n = int(period.replace("weeks", ""))
            start = now - timedelta(weeks=n)
        elif period.endswith("months") or period.endswith("month"):
            n = int(period.replace("months", "").replace("month", ""))
            start = now - pd.DateOffset(months=n)
        else:
            start = now - timedelta(weeks=2)
        start_mid = start.replace(hour=0, minute=0, second=0, microsecond=0)
        return _to_iso_z(start_mid)

    def get_to_date(self) -> str:
        return _to_iso_z(_now_utc())

    # -------------------------
    # Historical fetch + cache
    # -------------------------
    def _fetch_breeze_history(self, symbol: str, interval: str) -> pd.DataFrame:
        """Call Breeze.get_historical_data and normalize DataFrame."""
        try:
            resp = self.breeze.get_historical_data(
                interval=interval,
                stock_code=symbol,
                exchange_code="NSE",
                from_date=self.get_from_date(interval),
                to_date=self.get_to_date()
            )
        except Exception as e:
            logger.error(f"Breeze historical fetch error for {symbol}: {e}")
            return pd.DataFrame()

        if not resp or "Success" not in resp or not resp["Success"]:
            logger.warning(f"Breeze returned empty/failed response for {symbol}")
            return pd.DataFrame()

        df = pd.DataFrame(resp["Success"])
        if df.empty:
            return pd.DataFrame()

        df.columns = df.columns.astype(str).str.lower()

        if "timestamp" in df.columns and "datetime" not in df.columns:
            df.rename(columns={"timestamp": "datetime"}, inplace=True)

        if "datetime" not in df.columns:
            logger.error("Historical DF missing datetime column")
            return pd.DataFrame()

        df["datetime"] = pd.to_datetime(df["datetime"], errors="coerce")
        df = df.dropna(subset=["datetime"]).sort_values("datetime").reset_index(drop=True)
        # make naive
        df["datetime"] = df["datetime"].dt.tz_localize(None) if df["datetime"].dt.tz is not None else df["datetime"]

        for col in ["open", "high", "low", "close", "volume"]:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        return df

    def fetch_historical_cached(self, symbol: str, interval: str) -> pd.DataFrame:
        cache_key = f"{symbol}_{interval}"
        now_ts = time.time()
        if cache_key in self.history_cache:
            cached_df, ts = self.history_cache[cache_key]
            if (now_ts - ts) < 120 and isinstance(cached_df, pd.DataFrame) and not cached_df.empty:
                return cached_df
        df = self._fetch_breeze_history(symbol, interval)
        self.history_cache[cache_key] = (df, now_ts)
        return df

    # NOTE: removed REST-based intraday latest usage for live candles.
    def get_intraday_latest_candle(self, symbol: str, interval: str = BASE_INTERVAL) -> pd.DataFrame:
        """
        DEPRECATED: Breeze REST cannot be relied upon for live 'latest' closed candle.
        Use websocket-based CandleStreamSaver instead.
        """
        raise NotImplementedError("get_intraday_latest_candle is deprecated. Use websocket-based streams.")
    
    # -------------------------
    # Nifty50 total volume (TPOP)
    # -------------------------
    def _fetch_nifty50_volume(self, stock: str, interval: str, fetch_from: datetime, fetch_to: datetime) -> pd.DataFrame:
        """Fetch historical volume for a single Nifty component with explicit date range."""

        try:
            resp = self.breeze.get_historical_data(
                interval=interval,
                stock_code=stock,
                exchange_code="NSE",
                from_date=fetch_from.strftime("%Y-%m-%d %H:%M:%S"),
                to_date=fetch_to.strftime("%Y-%m-%d %H:%M:%S"),
                product_type="cash"
            )
        except Exception:
            logger.debug(f"Volume fetch failed for {stock}", exc_info=True)
            return pd.DataFrame()

        # Validate response
        if not resp or "Success" not in resp or not resp["Success"]:
            return pd.DataFrame()

        df = pd.DataFrame(resp["Success"])
        if df.empty:
            return pd.DataFrame()

        # Normalize column names
        df.columns = df.columns.astype(str).str.lower()

        # Rename timestamp → datetime if needed
        if "timestamp" in df.columns and "datetime" not in df.columns:
            df.rename(columns={"timestamp": "datetime"}, inplace=True)

        df["datetime"] = pd.to_datetime(df["datetime"], errors="coerce")
        df = df.dropna(subset=["datetime"]).reset_index(drop=True)

        if getattr(df["datetime"].dt, "tz", None) is not None:
            df["datetime"] = df["datetime"].dt.tz_localize(None)

        df["volume"] = pd.to_numeric(df.get("volume", 0), errors="coerce").fillna(0)

        # IMPORTANT: enforce range
        df = df[(df["datetime"] >= fetch_from) & (df["datetime"] <= fetch_to)]

        return df[["datetime", "volume"]]



    def get_nifty50_total_volume(self, interval: str, fetch_from: datetime, fetch_to: datetime) -> pd.DataFrame:
        """
        Parallel fetch volume for all NIFTY50 stocks inside missing date range.
        Returns DataFrame with columns: datetime, volume_tpop
        """

        futures = [
            self.executor.submit(self._fetch_nifty50_volume, stock, interval, fetch_from, fetch_to)
            for stock in NIFTY50_STOCKS
        ]

        frames = []
        for fut in futures:
            try:
                df = fut.result()
                if isinstance(df, pd.DataFrame) and not df.empty:
                    frames.append(df)
            except Exception:
                logger.debug("Volume future exception", exc_info=True)

        if not frames:
            logger.error("No NIFTY50 volume frames retrieved")
            return pd.DataFrame()

        df_concat = pd.concat(frames, ignore_index=True)

        # Aggregate total volume per bar
        df_total = df_concat.groupby("datetime", sort=True)["volume"].sum().reset_index()
        df_total.rename(columns={"volume": "volume_tpop"}, inplace=True)

        logger.info(f"TPOP calculated: {len(df_total)} bars in range")
        return df_total

    

# -------------------------
# Aggregation helpers
# -------------------------


def aggregate_data(df_5m: pd.DataFrame, timeframe: str) -> pd.DataFrame:
    """
    Aggregate 5m dataframe to the provided timeframe (pandas offset alias: '15T','1D',etc.)
    Expects df_5m index to be datetime or column 'datetime'.
    """
    if df_5m is None or df_5m.empty:
        return pd.DataFrame()

    # If datetime is column, set as index
    if 'datetime' in df_5m.columns:
        df_5m = df_5m.set_index(pd.to_datetime(df_5m['datetime']).dt.tz_localize(None))
    elif not isinstance(df_5m.index, pd.DatetimeIndex):
        df_5m.index = pd.to_datetime(df_5m.index).tz_localize(None) if getattr(df_5m.index, 'tz', None) else pd.to_datetime(df_5m.index)

    agg_map = {
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last",
        "volume_tpop": "sum"
    }

    df_resampled = df_5m.resample(timeframe).agg(agg_map).dropna(subset=["open"])
    return df_resampled


# -------------------------
# Initial fetch / backfill (unchanged)
# -------------------------


def initial_fetch_and_store(market_data: MarketData, db_mgr, symbol: str) -> bool:
    """
    Full history fetch (based on TIMEFRAME_CONFIG for BASE_INTERVAL), merge TPOP and store.
    Avoid writing duplicates by checking existing timestamps in DB.
    """
    logger.info("Starting initial historical fetch...")
    df_hist = market_data.fetch_historical_cached(symbol, BASE_INTERVAL)
    if df_hist is None or df_hist.empty:
        logger.error("Historical fetch returned empty.")
        return False

    # Merge TPOP
    df_tpop = market_data.get_nifty50_total_volume(BASE_INTERVAL)
    if df_tpop is None or df_tpop.empty:
        df_hist["volume_tpop"] = 0.0
    else:
        df_hist = df_hist.merge(df_tpop, on="datetime", how="left")
        df_hist["volume_tpop"] = df_hist["volume_tpop"].fillna(0)

    df_to_store = df_hist.drop(columns=["volume"], errors="ignore")

    # Remove rows that already exist in DB
    existing = get_existing_timestamps_db(db_mgr, symbol)
    
    if existing:
        df_to_store = df_to_store[~df_to_store['datetime'].apply(lambda d: d.to_pydatetime() if hasattr(d, "to_pydatetime") else d).isin(existing)]

    if df_to_store.empty:
        logger.info("No new rows to insert after comparing with DB.")
        return True

    try:
        ok = db_mgr.store_data(df_to_store, symbol)
        if ok:
            logger.info(f"Inserted {len(df_to_store)} historical rows for {symbol}")
            return True
        else:
            logger.error("db_mgr.store_data returned False.")
            return False
    except Exception:
        logger.exception("Error storing historical data")
        return False
def fetch_missing_history(market_data, db_mgr, symbol: str,  last_ts, days: int = 30) -> bool:
    """
    Fetch missing historical data for the given symbol and store in DB.
    - Uses last_ts if passed, otherwise fetches from DB.
    - Ensures UTC-aware timestamps.
    - Deduplicates against existing DB rows.
    """

    logger.info(f"""Backfill initiated for {symbol}\n---THIS IS BACKFILL---\n\n|   {last_ts}\n""")

    # -------------------------
    # 1) Get last stored timestamp
    # -------------------------
    if last_ts is None:
        try:
            if hasattr(db_mgr, "get_last_timestamp"):
                last_ts = db_mgr.get_last_timestamp(symbol)
        except Exception:
            logger.debug("get_last_timestamp failed", exc_info=True)

    if last_ts is None:
        logger.info("No DB data -> running initial fetch")
        return initial_fetch_and_store(market_data, db_mgr, symbol)

    # -------------------------
    # 2) Normalize last_ts to UTC-aware datetime
    # -------------------------
    if isinstance(last_ts, pd.Timestamp):
        last_ts = last_ts.to_pydatetime()
    elif isinstance(last_ts, str):
        last_ts = pd.to_datetime(last_ts).to_pydatetime()

    # If naive, localize to IST (assuming DB timestamps are IST)
    if last_ts.tzinfo is None:
        ist = timezone(timedelta(hours=5, minutes=30))
        last_ts = last_ts.replace(tzinfo=ist)

    # Convert to UTC
    last_ts_utc = last_ts.astimezone(timezone.utc)

    # -------------------------
    # 3) Build fetch window
    # -------------------------
    fetch_from = (last_ts_utc + timedelta(minutes=5)).isoformat()
    fetch_to   = datetime.utcnow().replace(tzinfo=timezone.utc).isoformat()
    logger.info(f"Fetching missing range -> {fetch_from} -> {fetch_to}")
    from_date_str = (last_ts + timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S")
    to_date_str   = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    # -------------------------
    # 4) Fetch data from Breeze
    # -------------------------
    try:
        logger.info(f"Fetching missing range -> {fetch_from} -> {fetch_to}")
        resp = market_data.breeze.get_historical_data(
            interval=BASE_INTERVAL,
            stock_code=symbol,
            exchange_code="NSE",
            from_date=from_date_str,
            to_date=to_date_str
        )
    except Exception:
        logger.exception("Breeze API error")
        return False

    if not resp or "Success" not in resp or not resp["Success"]:
        logger.info("No new data returned by Breeze")
        return True

    df = pd.DataFrame(resp["Success"])
    if df.empty:
        logger.info("No data returned after conversion")
        return True

    # -------------------------
    # 5) Normalize columns
    # -------------------------
    df.columns = df.columns.astype(str).str.lower()
    if "timestamp" in df.columns:
        df.rename(columns={"timestamp": "datetime"}, inplace=True)

    if "datetime" not in df.columns:
        logger.error("Missing datetime column")
        return False

    df["datetime"] = pd.to_datetime(df["datetime"], errors="coerce")
    df = df.dropna(subset=["datetime"])
    df["datetime"] = df["datetime"].dt.tz_localize(timezone.utc)

    for col in ["open", "high", "low", "close", "volume"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    # -------------------------
    # 6) Aggregate duplicates within fetch
    # -------------------------
    df = df.groupby("datetime", as_index=False).agg({
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last",
        "volume": "sum"
    })

    # -------------------------
    # 7) Merge TPOP (if available)
    # -------------------------
    df_tpop = market_data.get_nifty50_total_volume(BASE_INTERVAL,fetch_from=last_ts_utc + timedelta(minutes=5), fetch_to=datetime.utcnow().replace(tzinfo=UTC))
    if df_tpop is not None and not df_tpop.empty:
        df_tpop["datetime"] = pd.to_datetime(df_tpop["datetime"]).dt.tz_localize(timezone.utc)
        df = df.merge(df_tpop, on="datetime", how="left")
        df["volume_tpop"] = df.get("volume_tpop", 0).fillna(0)
    else:
        df["volume_tpop"] = 0

    # -------------------------
    # 8) Deduplication against DB
    # -------------------------
    existing = get_existing_timestamps_db(db_mgr, symbol)

    if existing:
        existing_ts = pd.to_datetime(list(existing), errors="coerce")
        existing_ts = existing_ts.dropna()

        if existing_ts.empty:
            existing_ts_set = set()
        else:
            if existing_ts.tz is not None:
                existing_ts = existing_ts.tz_convert("UTC").tz_localize(None)
            else:
                existing_ts = existing_ts.tz_localize("UTC").tz_localize(None)

            existing_ts_set = set(existing_ts)

    else:
        existing_ts_set = set()



    df_to_store = df[~df["datetime"].isin(existing_ts_set)]
    if df_to_store.empty:
        logger.info("No new candles after deduplication")
        return True

    # -------------------------
    # 9) Store new data
    # -------------------------
    try:
        ok = db_mgr.store_data(df_to_store, symbol)
        logger.info(f"Inserted {len(df_to_store)} new candles")
        return ok
    except Exception:
        logger.exception("Error storing new candles")
        return False

# -------------------------


class CandleStreamSaver:
    """
    Uses your connection.start_websocket(...) which returns a WebSocketCandleBuilder.
    Polls builder.get_completed_candles() and stores new closed candles to DB via db_mgr.store_data(df, symbol).

    Save format: SQLite / DB (db_mgr.store_data expects a pandas.DataFrame).
    """

    def __init__(self, market_data: MarketData, db_mgr, symbol: str = TARGET_SYMBOL,
                 poll_interval: float = 0.5):
        self.market_data = market_data
        self.db_mgr = db_mgr
        self.symbol = symbol
        self.poll_interval = max(0.1, float(poll_interval))
        self._stop_event = Event()
        self._thread: Optional[Thread] = None

        # builder will be created when start() is called
        self.builder = None

        # track last saved timestamps (naive datetimes)
        self._saved_ts_1m: Optional[datetime] = None
        self._saved_ts_5m: Optional[datetime] = None

    def _to_df_one_row(self, candle: dict) -> pd.DataFrame:
        """
        Convert a candle dict to single-row DataFrame with columns:
        datetime, open, high, low, close, volume, volume_tpop
        """
        dt = candle.get("datetime")
        if isinstance(dt, pd.Timestamp):
            dt = dt.to_pydatetime()
        # ensure naive
        if getattr(dt, "tzinfo", None):
            dt = dt.astimezone(pytz.UTC).replace(tzinfo=None)
        
        row = {
            "datetime": pd.to_datetime(dt),
            "open": float(candle.get("open", 0)),
            "high": float(candle.get("high", 0)),
            "low": float(candle.get("low", 0)),
            "close": float(candle.get("close", 0)),
            "volume": float(candle.get("volume", 0))
        }
        df = pd.DataFrame([row])
        df["datetime"] = df["datetime"].dt.floor("5T")

        return df

    def _attach_tpop(self, df: pd.DataFrame, ts: datetime) -> pd.DataFrame:
        """
        Try to attach volume_tpop for the ts.
        Uses market_data.get_nifty50_total_volume (may be expensive).
        """
        try:
            df_tpop = self.market_data.get_nifty50_total_volume(BASE_INTERVAL)
            if df_tpop is None or df_tpop.empty:
                df["volume_tpop"] = 0.0
                return df
            # normalize tpop datetimes to naive
            df_tpop["datetime"] = pd.to_datetime(df_tpop["datetime"]).dt.tz_localize(None)
            matched = df_tpop.loc[df_tpop["datetime"] == pd.to_datetime(ts)]
            v = float(matched["volume_tpop"].max()) if not matched.empty else 0.0
            df["volume_tpop"] = v
            return df
        except Exception:
            logger.debug("Failed to attach TPOP for live candle", exc_info=True)
            df["volume_tpop"] = 0.0
            return df

    def _store_if_new(self, df_row: pd.DataFrame, ts: datetime) -> bool:
        """
        Store df_row if ts not already in DB. Returns True if stored.
        """
        try:
            existing = get_existing_timestamps_db(self.db_mgr, self.symbol)
            # normalize ts to naive
            if getattr(ts, "tzinfo", None):
                ts_naive = ts.astimezone(pytz.UTC).replace(tzinfo=None)
            else:
                ts_naive = ts
            if ts_exists(ts_naive, existing):
                logger.debug(f"Candle  already exists in DB — skipping")
                return False

            ok = self.db_mgr.store_data(df_row, self.symbol)
            if ok:
                logger.info(f"Inserted live candle {ts_naive} for {self.symbol}")
                return True
            else:
                logger.error("db_mgr.store_data returned False when inserting live candle")
                return False
        except Exception:
            logger.exception("Error storing live candle")
            return False

    def _poll_loop(self):
        logger.info("CandleStreamSaver started poll loop")
        while not self._stop_event.is_set():
            try:
                completed_1m, completed_5m = self.builder.get_completed_candles()

                # 1m candle
                if completed_1m:
                    ts1 = completed_1m.get("datetime")
                    # ensure naive datetime
                    if getattr(ts1, "tzinfo", None):
                        ts1 = ts1.astimezone(pytz.UTC).replace(tzinfo=None)
                    if self._saved_ts_1m is None or ts1 != self._saved_ts_1m:
                        df_row = self._to_df_one_row(completed_1m)
                        df_row = self._attach_tpop(df_row, ts1)
                        stored = self._store_if_new(df_row, ts1)
                        if stored:
                            self._saved_ts_1m = ts1

                # 5m candle
                if completed_5m:
                    ts5 = completed_5m.get("datetime")
                    if getattr(ts5, "tzinfo", None):
                        ts5 = ts5.astimezone(pytz.UTC).replace(tzinfo=None)
                    if self._saved_ts_5m is None or ts5 != self._saved_ts_5m:
                        df_row = self._to_df_one_row(completed_5m)
                        df_row = self._attach_tpop(df_row, ts5)
                        stored = self._store_if_new(df_row, ts5)
                        if stored:
                            self._saved_ts_5m = ts5

            except Exception:
                logger.exception("Unhandled exception in CandleStreamSaver poll loop")

            self._stop_event.wait(self.poll_interval)
        logger.info("CandleStreamSaver poll loop stopping")

    def start(self, symbol: Optional[str] = None, builder_kwargs: Optional[dict] = None) -> Thread:
        """
        Start the websocket (via your start_websocket) and begin polling builder for completed candles.
        symbol: optional override (defaults to self.symbol)
        builder_kwargs: passed to start_websocket if non-empty
        """
        if self._thread and self._thread.is_alive():
            logger.warning("CandleStreamSaver already running")
            return self._thread

        symbol = symbol or self.symbol
        builder_kwargs = builder_kwargs or {}
        # start websocket and builder
        logger.info(f"Starting websocket candle builder for {symbol}")
        self.builder = start_websocket(symbol=symbol, **builder_kwargs) if callable(start_websocket) else start_websocket(symbol)

        self._stop_event.clear()
        self._thread = Thread(target=self._poll_loop, name=f"CandleStreamSaver-{symbol}", daemon=True)
        self._thread.start()
        return self._thread

    def stop(self, join: bool = False, timeout: Optional[float] = None):
        self._stop_event.set()
        try:
            if self.builder and hasattr(self.builder, "breeze") and hasattr(self.builder.breeze, "ws_disconnect"):
                # attempt to cleanly disconnect websocket (best-effort)
                try:
                    self.builder.breeze.ws_disconnect()
                except Exception:
                    logger.debug("Error calling ws_disconnect on breeze client", exc_info=True)
        except Exception:
            pass

        if join and self._thread:
            self._thread.join(timeout=timeout)


# -------------------------
# Convenience wiring function
# -------------------------


def start_realtime_persistence(market_data: MarketData, db_mgr, symbol: str = TARGET_SYMBOL,
                               poll_interval: float = 0.5) -> Tuple[CandleStreamSaver, Thread]:
    """
    Start websocket-based candle builder + saver.
    Returns the saver instance and the thread object.
    """
    saver = CandleStreamSaver(market_data=market_data, db_mgr=db_mgr, symbol=symbol, poll_interval=poll_interval)
    thr = saver.start(symbol=symbol)
    return saver, thr


# -------------------------
# Helper to create Breeze client (unchanged)
# -------------------------


def create_breeze_client(api_key: str, secret_key: str, session_key: str):
    """
    Helper to create and authenticate BreezeConnect client.
    Returns BreezeConnect instance or raises if fails.
    """
    try:
        from breeze_connect import BreezeConnect  # lazy import
    except Exception as e:
        raise ImportError("breeze-connect is required. Install via 'pip install breeze-connect'") from e

    client = BreezeConnect(api_key=api_key)
    client.generate_session(api_secret=secret_key, session_token=session_key)
    return client


# -------------------------
# Example usage (for app.py)
# -------------------------
#
# from data import create_breeze_client, MarketData, fetch_missing_history, start_realtime_persistence, DatabaseManager
#
# breeze = create_breeze_client(API_KEY, SECRET_KEY, SESSION_KEY)
# market_data = MarketData(breeze)
# db = DatabaseManager()
#
# # Ensure last 30 days are present (one-time at startup)
# fetch_missing_history(market_data, db, "NIFTY", days=30)
#
# # Start websocket-based real-time persistence
# saver, thread = start_realtime_persistence(market_data, db, "NIFTY", poll_interval=0.5)
#
# # When shutting down:
# saver.stop(join=True)
# market_data.stop_all()
# db.close()
#
# -------------------------
# End of module
#
