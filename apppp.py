# app.py (websocket-only, serialised REST calls, robust shutdown)
import os
import signal
import threading
import time
import logging
import sys
import sqlite3
from datetime import datetime
from dotenv import load_dotenv
from flask import Flask, render_template, request, session, jsonify
import pandas as pd
from concurrent.futures import ThreadPoolExecutor

# Local imports (your modules)
from connection import BreezeAuth, SessionManager, start_websocket_with_candles
from data import MarketData, fetch_missing_history, BASE_INTERVAL
from database import DatabaseManager
from order_manager import OrderManager
from chart import create_bokeh_chart, update_signals
from algorithm import trading_signal

load_dotenv()

# -----------------------
# Logging
# -----------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.FileHandler("app.log"), logging.StreamHandler()],
)
logger = logging.getLogger("FlaskApp")

# -----------------------
# Flask app
# -----------------------
app = Flask(__name__)
app.secret_key = os.getenv("FLASK_SECRET_KEY", "supersecretkey")

# -----------------------
# Breeze session & clients
# -----------------------
logger.info("Initializing Breeze session via SessionManager...")
auth = BreezeAuth(api_key=os.getenv("BREEZE_API_KEY"),
                  api_secret=os.getenv("BREEZE_SECRET_KEY"))
session_manager = SessionManager(broker_auth_instance=auth)
breeze = session_manager.get_breeze()

# -----------------------
# MarketData and DB
# -----------------------
# Force MarketData executor single-worker to serialise TPOP component fetches
md = MarketData(breeze_client=breeze, max_workers=1)
# Replace executor with a single-thread executor (defensive)
try:
    md.executor.shutdown(wait=False)
except Exception:
    pass
md.executor = ThreadPoolExecutor(max_workers=1)

# keep original DB manager (used by main thread / HTTP requests)
db_mgr = DatabaseManager(db_path=os.getenv("MARKET_DB_PATH", "market_data.db"))
order_mgr = OrderManager(breeze, session_manager, market_data=md)

# -----------------------
# Runtime state
# -----------------------
latest_signals = {}          # symbol -> DataFrame for plotting signals
running_algo_threads = {}    # symbol -> Thread
websocket_savers = {}        # symbol -> WebsocketSaver instance

# -----------------------
# Shutdown and Ctrl+C behavior
# -----------------------
_shutdown_event = threading.Event()
_force_exit = {"value": False}   # mutable holder so signal handler can set it

def _set_shutdown():
    _shutdown_event.set()

def is_shutting_down():
    return _shutdown_event.is_set()

def _signal_handler(sig, frame):
    # First Ctrl+C -> graceful shutdown
    if not _shutdown_event.is_set():
        logger.info("Ctrl+C detected — initiating graceful shutdown...")
        _set_shutdown()
        threading.Thread(target=_shutdown, name="ShutdownThread", daemon=True).start()
    else:
        # Second Ctrl+C -> force exit immediately
        logger.info("Second Ctrl+C detected — forcing immediate exit.")
        _force_exit["value"] = True
        try:
            os._exit(1)
        except Exception:
            sys.exit(1)

signal.signal(signal.SIGINT, _signal_handler)
signal.signal(signal.SIGTERM, _signal_handler)

# -----------------------
# Helpers: thread-safe short-lived DB access for background threads
# (unchanged from your original)
# -----------------------
def safe_get_all_data(db_path, symbol: str) -> pd.DataFrame:
    try:
        conn = sqlite3.connect(db_path, detect_types=sqlite3.PARSE_DECLTYPES, check_same_thread=False)
        df = pd.read_sql(
            """
            SELECT *
            FROM ohlc_5m_data
            WHERE symbol = ?
            ORDER BY timestamp ASC
            """,
            conn,
            params=(symbol,),
            parse_dates=["timestamp"]
        )
        conn.close()
        if df.empty:
            return pd.DataFrame()
        df.set_index("timestamp", inplace=True)
        if "symbol" in df.columns:
            df = df.drop(columns=["symbol"])
        return df
    except Exception as e:
        logger.exception("safe_get_all_data error for %s: %s", symbol, e)
        return pd.DataFrame()

def safe_store_rows(db_path, df: pd.DataFrame, symbol: str) -> bool:
    # ... same as original (omitted here for brevity) ...
    # copy your existing safe_store_rows implementation verbatim
    try:
        # Prepare rows
        rows = []
        df_cols = [c.lower() for c in df.columns]
        df = df.copy()
        if "datetime" not in df.columns:
            try:
                df["datetime"] = pd.to_datetime(df.index)
            except Exception:
                df["datetime"] = pd.NaT
        df["datetime"] = pd.to_datetime(df["datetime"], errors="coerce")
        df = df.dropna(subset=["datetime"])
        df = df.drop_duplicates(subset=["datetime"])
        for _, row in df.iterrows():
            rows.append(
                (
                    pd.to_datetime(row["datetime"]).strftime("%Y-%m-%d %H:%M:%S"),
                    symbol,
                    float(row.get("open", None)) if not pd.isna(row.get("open", None)) else None,
                    float(row.get("high", None)) if not pd.isna(row.get("high", None)) else None,
                    float(row.get("low", None)) if not pd.isna(row.get("low", None)) else None,
                    float(row.get("close", None)) if not pd.isna(row.get("close", None)) else None,
                    float(row.get("volume_tpop", row.get("volume_tpop", 0))) if not pd.isna(row.get("volume_tpop", 0)) else 0.0
                )
            )
        conn = sqlite3.connect(db_path, detect_types=sqlite3.PARSE_DECLTYPES, check_same_thread=False)
        cur = conn.cursor()
        cur.executemany(
            """
            INSERT OR IGNORE INTO ohlc_5m_data
            (timestamp, symbol, open, high, low, close, volume_tpop)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )
        conn.commit()
        conn.close()
        logger.info("safe_store_rows: stored %d rows for %s", len(rows), symbol)
        return True
    except Exception as e:
        logger.exception("safe_store_rows error for %s: %s", symbol, e)
        return False

# -----------------------
# Signal logging to Excel (unchanged)
# -----------------------
def log_signal_to_excel(signal_row, file_path="signals.xlsx"):
    # copy your implementation...
    try:
        if isinstance(signal_row, dict):
            df_new = pd.DataFrame([signal_row])
        elif isinstance(signal_row, pd.Series):
            df_new = signal_row.to_frame().T
        elif isinstance(signal_row, pd.DataFrame):
            df_new = signal_row
        else:
            df_new = pd.DataFrame([{"signal": str(signal_row)}])

        if "datetime" in df_new.columns:
            df_new["datetime"] = pd.to_datetime(df_new["datetime"], errors="coerce")

        if os.path.exists(file_path):
            try:
                existing = pd.read_excel(file_path)
                combined = pd.concat([existing, df_new], ignore_index=True)
            except Exception:
                combined = df_new
        else:
            combined = df_new

        combined.to_excel(file_path, index=False)
        logger.info("Logged signal row to excel: %s", df_new.to_dict(orient="records"))
    except Exception as e:
        logger.exception("Failed to log signal to excel: %s", e)

# -----------------------
# Rate limiter for Breeze historical calls
# -----------------------
class RateLimiter:
    """
    Simple token-window rate limiter for historical API calls.
    Allows `max_calls` per `period_seconds`.
    """
    def __init__(self, max_calls: int = 55, period_seconds: int = 60):
        self.max_calls = int(max_calls)
        self.period = int(period_seconds)
        self.lock = threading.Lock()
        self.calls = 0
        self.window_start = time.time()

    def acquire(self):
        with self.lock:
            now = time.time()
            if now - self.window_start >= self.period:
                # reset window
                self.window_start = now
                self.calls = 0
            if self.calls < self.max_calls:
                self.calls += 1
                return True
            return False

    def wait_for_slot(self, timeout: float = 30.0):
        start = time.time()
        while True:
            if _force_exit["value"]:
                return False
            if self.acquire():
                return True
            if (time.time() - start) >= timeout:
                return False
            time.sleep(0.5)

# build limiter from env if present
HIST_LIMIT = int(os.getenv("HIST_MAX_PER_MIN", "55"))
HIST_RATE_LIMITER = RateLimiter(max_calls=HIST_LIMIT, period_seconds=60)

# Ensure we call breeze original (not wrapper) inside our wrapper
if not hasattr(breeze, "_orig_get_historical_data"):
    breeze._orig_get_historical_data = getattr(breeze, "get_historical_data", None)

def rate_limited_get_historical(*args, **kwargs):
    """
    Waits for a slot then calls Breeze's original get_historical_data.
    Handles in-body 'limit exceed' responses by backing off.
    """
    if _force_exit["value"]:
        return None

    ok = HIST_RATE_LIMITER.wait_for_slot(timeout=float(os.getenv("HIST_WAIT_TIMEOUT", "60")))
    if not ok:
        logger.warning("Rate limiter timed out or forced exit; skipping historical call.")
        return None

    orig = getattr(breeze, "_orig_get_historical_data", None)
    if orig is None:
        logger.error("Breeze client has no original get_historical_data method.")
        return None

    try:
        resp = orig(*args, **kwargs)
    except Exception as e:
        logger.warning("Historical API call raised exception: %s", e, exc_info=True)
        time.sleep(1.0)
        return None

    # handle rate-limit replies inside response body
    if isinstance(resp, dict):
        status = resp.get("Status") or resp.get("status")
        err = str(resp.get("Error", "")).lower()
        if status == 5 or "limit" in err:
            logger.warning("Breeze returned rate-limit: %s — backing off a bit", resp)
            time.sleep(5.0)
            return None

    return resp

# Monkey-patch breeze.get_historical_data -> our rate-limited wrapper
breeze.get_historical_data = rate_limited_get_historical

# -----------------------
# Helper: convert DB->candle df for chart/strategy (main thread friendly)
# -----------------------
def db_df_to_candle_df(df_db: pd.DataFrame) -> pd.DataFrame:
    if df_db is None or df_db.empty:
        return pd.DataFrame()

    idx_name = df_db.index.name or "index"
    df = df_db.reset_index().rename(columns={idx_name: "datetime", "timestamp": "datetime"})
    df.columns = [c.lower() for c in df.columns]

    if "datetime" in df.columns:
        df["datetime"] = pd.to_datetime(df["datetime"], errors="coerce")
        df = df.dropna(subset=["datetime"]).reset_index(drop=True)
    else:
        return pd.DataFrame()

    for col in ["open", "high", "low", "close", "volume_tpop"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    return df

# -----------------------
# Algorithm thread (reads DB) — uses safe_get_all_data to avoid cross-thread sqlite connection reuse
# -----------------------
def run_algorithm(symbol: str, trader_type: str, no_of_lots: int):
    thread_logger = logging.getLogger(f"AlgoThread-{symbol}")
    thread_logger.info(f"Algorithm thread started for symbol={symbol}, trader_type={trader_type}")
    last_time = None

    db_path = db_mgr.db_path if hasattr(db_mgr, "db_path") else os.getenv("MARKET_DB_PATH", "market_data.db")

    while not is_shutting_down():
        try:
            # fetch using thread-safe helper (short-lived connection)
            df_db = safe_get_all_data(db_path, symbol)
            if df_db is None or df_db.empty:
                thread_logger.warning("No data in DB yet for %s, sleeping...", symbol)
                time.sleep(5)
                continue

            df = db_df_to_candle_df(df_db)
            # ---- FIX datetime missing issue ----
            if "datetime" not in df.columns:
                if "date" in df.columns:
                    thread_logger.warning("df missing 'datetime', using 'date' instead.")
                    df["datetime"] = pd.to_datetime(df["date"], errors="coerce")
                else:
                    thread_logger.error("df has NO datetime field. Columns -> %s", df.columns)
                    time.sleep(2)
                    continue

            if df.empty or len(df) < 5:
                thread_logger.info(
                    "Insufficient bars (%d) for strategy, sleeping...",
                    len(df) if not df.empty else 0
                )
                time.sleep(5)
                continue
            if "datetime" not in df.columns:
                thread_logger.error("❌ DataFrame has NO datetime column. Columns = %s", df.columns.tolist())
                thread_logger.error("Sample rows =\n%s", df.head(5))
                time.sleep(5)
                continue
            # Current last candle timestamp (datetime series in the normalized df)
            current_ts = df["datetime"].iloc[-1]

            # -------------------------------------------------
            # Only run strategy when NEW 5-minute candle arrives
            # -------------------------------------------------
            if last_time is not None and current_ts == last_time:
                # No new candle -> sleep briefly
                time.sleep(1)
                continue

            # NEW candle detected -> update last_time
            last_time = current_ts

            # -------------------------------------------------
            # Run strategy
            # -------------------------------------------------
            signal_data = trading_signal(df)
            thread_logger.info("RAW SIGNAL DATA -> %s", signal_data)
            sig = signal_data.get("signal", "HOLD") if isinstance(signal_data, dict) else "HOLD"

            thread_logger.info(" NEW 5m candle -> Signal for %s = %s", symbol, sig)

            # Always write the raw signal row to Excel (user requested)
            try:
                log_row = {
                    "datetime": current_ts,
                    "symbol": symbol,
                    "signal": sig,
                    "stop_loss": signal_data.get("stop_loss") if isinstance(signal_data, dict) else None,
                    "take_profit": signal_data.get("take_profit") if isinstance(signal_data, dict) else None,
                    "last_price": df["close"].iloc[-1] if "close" in df.columns else None,
                    # optionally keep raw payload as string
                    "raw_signal": str(signal_data)
                }
                
                thread_logger.info("Signal written to Excel -> %s", sig)
            except Exception as e:
                thread_logger.error("Failed to write signal to Excel: %s", e, exc_info=True)

            # Save for chart overlay (keeps showing on UI)
            latest_signals[symbol] = pd.DataFrame([{
                "Signal": sig,
                "stop_loss": signal_data.get("stop_loss") if isinstance(signal_data, dict) else None,
                "take_profit": signal_data.get("take_profit") if isinstance(signal_data, dict) else None,
                "x": len(df) - 1,
                "low": df["low"].iloc[-1] if "low" in df.columns else None,
                "high": df["high"].iloc[-1] if "high" in df.columns else None,
            }])

            # Place order ONLY on a new candle & non-HOLD signal
            if sig != "HOLD":
                thread_logger.info("""
                
                this is ordermanager block
                
                
                """)
                try:
                    order_mgr.trader_type = trader_type
                    
                    order_mgr.place_order(
                        symbol=symbol,
                        side=sig,
                        qty=no_of_lots,
                        entry_price=df["close"].iloc[-1] if "close" in df.columns else None,
                        stop_loss=signal_data.get("stop_loss") if isinstance(signal_data, dict) else None,
                        take_profit=signal_data.get("take_profit") if isinstance(signal_data, dict) else None
                    )
                except Exception as e:
                    thread_logger.error("Order placement failed: %s", e, exc_info=True)

            # short wait
            time.sleep(1)

        except Exception as e:
            thread_logger.error("Unhandled exception in algo loop: %s", e, exc_info=True)
            time.sleep(5)

    thread_logger.info("Algorithm thread exiting for %s", symbol)

# -----------------------
# WebsocketSaver (polls builder.get_completed_candles())
# uses safe_store_rows to persist rows safely from websocket thread
# -----------------------
class WebsocketSaver:
    def __init__(self, market_data: MarketData, db_mgr: DatabaseManager,
                 symbol: str = "NIFTY", poll_interval: float = 0.5):
        self.market_data = market_data
        self.db_mgr = db_mgr
        self.symbol = symbol.upper()
        self.poll_interval = max(0.1, float(poll_interval))
        self._stop_event = threading.Event()
        self._thread = None
        self.builder = None
        self._last_saved_ts = None
        # small TPOP cache
        self._tpop_cache_ts = None
        self._tpop_cache_df = None
        # db path for safe helpers
        self._db_path = db_mgr.db_path if hasattr(db_mgr, "db_path") else os.getenv("MARKET_DB_PATH", "market_data.db")

    def _candle_to_df(self, candle: dict) -> pd.DataFrame:
        dt = candle.get("datetime")
        pd_dt = pd.to_datetime(dt, errors="coerce")
        if getattr(pd_dt, "tz", None) is not None:
            try:
                pd_dt = pd_dt.tz_convert(None)
            except Exception:
                pd_dt = pd_dt.tz_localize(None)
        pd_dt = pd_dt.tz_localize(None) if getattr(pd_dt, "tz", None) else pd_dt
        row = {
            "datetime": pd_dt,
            "open": float(candle.get("open", 0)),
            "high": float(candle.get("high", 0)),
            "low": float(candle.get("low", 0)),
            "close": float(candle.get("close", 0)),
        }
        return pd.DataFrame([row])

    def _get_tpop_df_for_ts(self, ts):
        ts_key = pd.to_datetime(ts)
        if self._tpop_cache_ts is not None and pd.to_datetime(self._tpop_cache_ts) == ts_key and self._tpop_cache_df is not None:
            return self._tpop_cache_df

        try:
            df_tpop = self.market_data.get_nifty50_total_volume(BASE_INTERVAL)
            if df_tpop is None or df_tpop.empty:
                self._tpop_cache_ts = ts_key
                self._tpop_cache_df = pd.DataFrame()
                return self._tpop_cache_df
            df_tpop["datetime"] = pd.to_datetime(df_tpop["datetime"], errors="coerce").dt.tz_localize(None)
            self._tpop_cache_ts = ts_key
            self._tpop_cache_df = df_tpop
            return df_tpop
        except Exception:
            logger.exception("Failed to fetch TPOP for %s", self.symbol)
            self._tpop_cache_ts = ts_key
            self._tpop_cache_df = pd.DataFrame()
            return self._tpop_cache_df

    def _attach_tpop(self, df_row: pd.DataFrame, ts: datetime) -> pd.DataFrame:
        try:
            df_tpop = self._get_tpop_df_for_ts(ts)
            if df_tpop is None or df_tpop.empty:
                df_row["volume_tpop"] = 0.0
                return df_row
            matched = df_tpop.loc[df_tpop["datetime"] == pd.to_datetime(ts)]
            v = float(matched["volume_tpop"].max()) if not matched.empty else 0.0
            df_row["volume_tpop"] = v
            return df_row
        except Exception:
            logger.exception("Failed to compute TPOP for %s", self.symbol)
            df_row["volume_tpop"] = 0.0
            return df_row
    # ---------------- MARKET TIME CHECK ----------------
    def _is_market_time(self, ts: pd.Timestamp) -> bool:
        """
        NSE Market Time Filter: 09:15 to 15:30 IST
        """
        if ts.weekday() >= 5:  # Saturday / Sunday
            return False

        market_open = ts.replace(hour=9, minute=15, second=0, microsecond=0)
        market_close = ts.replace(hour=15, minute=30, second=0, microsecond=0)

        return market_open <= ts <= market_close

    # ---------------- CANDLE VALIDATION ----------------
    def _validate_candle(self, df_row: pd.DataFrame) -> bool:
        ohlc = ["open", "high", "low", "close"]

        # Null OHLC check
        for c in ohlc:
            if pd.isna(df_row[c].iloc[0]):
                return False

        # Volume check (covers volume, fut_volume, volume_tpop)
        vol = None
        for c in ["volume", "fut_volume", "volume_tpop"]:
            if c in df_row.columns:
                vol = df_row[c].iloc[0]
                break

        if vol is None or vol <= 0:
            return False

        return True



    def _store_if_new(self, df_row: pd.DataFrame, ts: datetime) -> bool:
        try:
            # ----------------------------------------------------
            # 1) Convert timestamp -> naive datetime (no timezone)
            # ----------------------------------------------------
            ts_naive = pd.to_datetime(ts, errors="coerce")
            if getattr(ts_naive, "tz", None) is not None:
                ts_naive = ts_naive.tz_convert(None)
            ts_naive = ts_naive.tz_localize(None) if getattr(ts_naive, "tz", None) else ts_naive

            # ----------------------------------------------------
            # 2) **Market Hours Check**  (ADD HERE)
            # ----------------------------------------------------
            if not self._is_market_time(ts_naive):
                logger.debug("Candle %s is outside market hours — skipping", ts_naive)
                return False

            # ----------------------------------------------------
            # 3) Fetch existing timestamps efficiently
            # ----------------------------------------------------
            existing_df = safe_get_all_data(self._db_path, self.symbol)
            existing = set()
            if isinstance(existing_df, pd.DataFrame) and not existing_df.empty:
                try:
                    existing = set(pd.to_datetime(existing_df.index).to_pydatetime())
                except:
                    if "timestamp" in existing_df.columns:
                        existing = set(pd.to_datetime(existing_df["timestamp"]).to_pydatetime())
                    elif isinstance(df_existing.index, pd.DatetimeIndex):
                        existing = set(pd.to_datetime(df_existing.index).to_pydatetime())

            # ----------------------------------------------------
            # 4) Skip if candle already stored
            # ----------------------------------------------------
            if ts_naive in existing:
                logger.debug("Candle %s already exists for %s — skipping", ts_naive, self.symbol)
                return False

            # ----------------------------------------------------
            # 5) TPOP Volume Attachment
            # ----------------------------------------------------
            df_row = self._attach_tpop(df_row, ts_naive)

            # ----------------------------------------------------
            # 6) **Validate Candle Before Storing** (ADD HERE)
            # ----------------------------------------------------
            if not self._validate_candle(df_row):
                logger.debug("Candle %s failed validation — skipping", ts_naive)
                return False

            # ----------------------------------------------------
            # 7) Store Valid Candle
            # ----------------------------------------------------
            ok = safe_store_rows(self._db_path, df_row, self.symbol)
            if ok:
                logger.info("Stored 5m candle %s for %s", ts_naive, self.symbol)
                self._last_saved_ts = ts_naive
                return True
            else:
                logger.error("safe_store_rows returned False for %s @ %s", self.symbol, ts_naive)
                return False

        except Exception:
            logger.exception("Error while storing candle for %s", self.symbol)
            return False

    def _poll(self):
        logger.info("WebsocketSaver poll loop started for %s", self.symbol)
        while not (self._stop_event.is_set() or is_shutting_down()):
            try:
                if not self.builder:
                    time.sleep(0.2)
                    continue

                completed_1m, completed_5m = self.builder.get_completed_candles()

                if completed_5m:
                    ts5 = completed_5m.get("datetime")
                    if ts5 is None:
                        time.sleep(self.poll_interval)
                        continue

                    ts_naive = pd.to_datetime(ts5, errors="coerce")
                    if getattr(ts_naive, "tz", None) is not None:
                        ts_naive = ts_naive.tz_convert(None)
                    ts_naive = ts_naive.tz_localize(None) if getattr(ts_naive, "tz", None) else ts_naive

                    if self._last_saved_ts is None or ts_naive != self._last_saved_ts:
                        df_row = self._candle_to_df(completed_5m)
                        self._store_if_new(df_row, ts_naive)

                time.sleep(self.poll_interval)

            except Exception:
                logger.exception("Unhandled exception in WebsocketSaver.poll")

        logger.info("WebsocketSaver poll loop stopping for %s", self.symbol)

    def start(self):
        if self._thread and self._thread.is_alive():
            logger.warning("WebsocketSaver already running for %s", self.symbol)
            return self._thread

        logger.info("Starting websocket builder for %s", self.symbol)
        # start_websocket_with_candles connects and returns builder
        self.builder = start_websocket_with_candles(symbol=self.symbol)

        self._stop_event.clear()
        self._thread = threading.Thread(target=self._poll, name=f"WebsocketSaver-{self.symbol}", daemon=True)
        self._thread.start()
        return self._thread

    def stop(self, join: bool = True, timeout: float = 2.0):
        logger.info("Stopping WebsocketSaver for %s", self.symbol)
        self._stop_event.set()
        try:
            if self.builder and hasattr(self.builder, "breeze"):
                try:
                    if hasattr(self.builder.breeze, "ws_disconnect"):
                        self.builder.breeze.ws_disconnect()
                except Exception:
                    logger.debug("Error calling ws_disconnect", exc_info=True)
        except Exception:
            logger.debug("Error while attempting websocket disconnect", exc_info=True)

        if join and self._thread:
            self._thread.join(timeout)

# -----------------------
# Helpers to manage savers and algo threads
# -----------------------
def start_realtime_for_symbol(symbol: str):
    sym = symbol.upper()
    if sym in websocket_savers:
        logger.debug("Realtime websocket already running for %s", sym)
        return

    saver = WebsocketSaver(market_data=md, db_mgr=db_mgr, symbol=sym, poll_interval=float(os.getenv("WS_POLL_INTERVAL", "0.5")))
    saver.start()
    websocket_savers[sym] = saver
    logger.info("Started websocket-based realtime saver for %s", sym)

def stop_realtime_for_symbol(symbol: str):
    sym = symbol.upper()
    saver = websocket_savers.pop(sym, None)
    if saver:
        saver.stop(join=True)
        logger.info("Stopped websocket saver for %s", sym)
@app.route("/", methods=["GET", "POST"])
def index():
    route_logger = logging.getLogger("FlaskRoute-/")
    symbol = session.get("symbol", "NIFTY")
    trader_type = session.get("trader_type", "paper")
    no_of_lots = session.get("no_of_lots", 1)

    # Ensure it's integer
    try:
        no_of_lots = int(no_of_lots)
    except Exception:
        no_of_lots = 1

    # enforce minimum
    if no_of_lots < 1:
        no_of_lots = 1

    if request.method == "POST":
        symbol = request.form.get("symbol", symbol).upper()
        trader_type = request.form.get("trader_type", trader_type)

        # Convert form input to int immediately
        try:
            no_of_lots = int(request.form.get("no_of_lots", no_of_lots))
        except Exception:
            no_of_lots = 1

        # enforce limit again
        if no_of_lots < 1:
            no_of_lots = 1

        # Save in session
        session["symbol"] = symbol
        session["trader_type"] = trader_type
        session["no_of_lots"] = no_of_lots

        # Start algorithm thread if not already running
        if symbol not in running_algo_threads:
            route_logger.info(f"Starting algorithm thread for {symbol} with {no_of_lots} lots")
            t = threading.Thread(
                target=run_algorithm,
                args=(symbol, trader_type, int(no_of_lots)),
                daemon=True
            )
            t.start()
            running_algo_threads[symbol] = t

        # Start websocket saver
        start_realtime_for_symbol(symbol)

    # Always read data from DB to display chart
    df_db = db_mgr.get_all_data(symbol)
    df_for_chart = db_df_to_candle_df(df_db)

    return render_template("index.html", symbol=symbol)


# ---------------------------
# Option chain endpoint (used by your UI)
# ---------------------------
@app.route("/option_chain_live", methods=["GET"])
def option_chain_live():
    """
    Return option chain rows for the currently selected symbol (UI polls this).
    Tries market_data.get_option_chain(symbol) if available; otherwise returns empty.
    """
    symbol = request.args.get("symbol", session.get("symbol", "NIFTY"))
    try:
        if hasattr(md, "get_option_chain"):
            rows = md.get_option_chain(symbol)
            # ensure it's serializable list of dicts
            if isinstance(rows, pd.DataFrame):
                rows = rows.fillna(value=None).to_dict(orient="records")
            elif not isinstance(rows, list):
                rows = list(rows) if rows is not None else []
        else:
            # fallback: try optionchain.fetch_option_chain if present
            try:
                from optionchain import fetch_option_chain
                rows = fetch_option_chain(symbol,session_manager) or []
                if isinstance(rows, pd.DataFrame):
                    rows = rows.fillna(value=None).to_dict(orient="records")
            except Exception:
                rows = []
    except Exception as e:
        logger.exception("option_chain_live error: %s", e)
        rows = []

    return jsonify({"status": "ok", "data": rows})

# ---------------------------
# Trades API Endpoints (robust)
# ---------------------------
def _safe_trade_log_records():
    try:
        df = order_mgr.trade_log.copy()
        if df is None or df.empty:
            return []
        # Ensure serializable dtypes
        df = df.fillna(0)
        # convert Timestamp -> iso str
        for col in ("entry_time", "exit_time"):
            if col in df.columns:
                df[col] = df[col].apply(lambda x: x.isoformat() if hasattr(x, "isoformat") else x)
        return df.to_dict(orient="records")
    except Exception:
        logger.exception("Failed to convert trade_log to records")
        return []

@app.route("/trades", methods=["GET"])
def get_trades():
    """Return all trades with full details"""
    return jsonify({"status": "ok", "data": _safe_trade_log_records()})

@app.route("/open-trades", methods=["GET"])
def get_open_trades():
    """Return only OPEN trades"""
    try:
        df = order_mgr.trade_log.copy()

        if df is None or df.empty:
            print("\n⚠️ No trades stored yet\n")
            return jsonify({"status": "ok", "data": []})

        if "status" in df.columns:
            df_open = df[df["status"] == "OPEN"].fillna(0)

            # ------- PRINTING TRADES IN CONSOLE --------
            print("\n📌 ===== OPEN TRADES =====")
            print(df_open.to_string(index=False))
            print("📌 ========================\n")

            return jsonify({"status": "ok", "data": df_open.to_dict(orient="records")})

        print("\n⚠️ No status column in trade log\n")
        return jsonify({"status": "ok", "data": []})

    except Exception:
        logger.exception("get_open_trades failed")
        return jsonify({"status": "error", "data": []}), 500


@app.route("/closed-trades", methods=["GET"])
def get_closed_trades():
    """Return only CLOSED trades"""
    try:

        df = order_mgr.trade_log.copy()
        if df is None or df.empty:
            return jsonify({"status": "ok", "data": []})
        if "status" in df.columns:
            df_closed = df[df["status"] == "CLOSED"].fillna(0)
       
            return jsonify({"status": "ok", "data": df_closed.to_dict(orient="records")})
        return jsonify({"status": "ok", "data": []})
    except Exception:
        logger.exception("get_closed_trades failed")
        return jsonify({"status": "error", "data": []}), 500
@app.route("/ltp/<symbol>", methods=["GET"])
def get_ltp(symbol):
    try:
        global order_mgr
        ltp_value = order_mgr._get_ltp(symbol)

        return jsonify({
            "symbol": symbol,
            "ltp": ltp_value
        })

    except Exception as e:
        logger.error("Error in /ltp/%s → %s", symbol, e, exc_info=True)
        return jsonify({"error": str(e)}), 500
@app.route("/pnl", methods=["GET"])
def get_pnl():
    """Return total P/L and current balance"""
    try:
        df = order_mgr.trade_log.copy()
        if df is None or df.empty or "status" not in df.columns:
            total_pl = 0.0
        else:
            closed = df[df["status"] == "CLOSED"]
            if "p_l" in closed.columns:
                total_pl = round(closed["p_l"].fillna(0).astype(float).sum(), 2)
            else:
                total_pl = 0.0

        balance = round(getattr(order_mgr, "paper_balance", 0.0), 2)
        return jsonify({"status": "ok", "total_pl": total_pl, "current_balance": balance})
    except Exception:
        logger.exception("get_pnl failed")
        return jsonify({"status": "error", "total_pl": 0.0, "current_balance": 0.0}), 500

@app.route("/exit/<trade_id>", methods=["POST"])
def api_exit_trade(trade_id):
    try:
        # Convert trade_id safely
        try:
            tid = int(trade_id)
        except ValueError:
            tid = trade_id

        # Attempt to close the trade
        result = order_mgr.close_position({"id": tid}, reason="MANUAL EXIT")

        # Check the result
        if not isinstance(result, dict):
            logger.error("close_position returned invalid result: %s", result)
            return jsonify({"success": False, "error": "Invalid internal result"}), 500

        return jsonify(result)

    except Exception as e:
        # Log full exception with traceback
        logger.exception("Error while exiting trade ID %s", trade_id)
        return jsonify({"success": False, "error": str(e)}), 500

# -----------------------
# Shutdown helper (unchanged)
# -----------------------
def _shutdown(signum=None, frame=None):
    logger.info("Shutdown signal received. Stopping websocket savers and threads...")
    _set_shutdown()

    # Stop all websocket savers
    for sym in list(websocket_savers.keys()):
        try:
            stop_realtime_for_symbol(sym)
        except Exception:
            logger.exception("Error stopping websocket saver for %s", sym)

    # Stop MarketData executors
    try:
        md.stop_all()
    except Exception:
        logger.exception("Error stopping MarketData resources")

    # Close DB
    try:
        db_mgr.close()
    except Exception:
        logger.exception("Error closing DB")

    # Stop order manager monitor
    try:
        order_mgr.stop_monitor()
    except Exception:
        logger.exception("Error stopping OrderManager monitor")

    logger.info("Shutdown complete.")

# -----------------------
# Main: initial backfill once (serialised) and start realtime
# -----------------------
if __name__ == "__main__":
    logger.info("Application starting...")

    # 1) Historical backfill
    BACKFILL_TIMEOUT = float(os.getenv("BACKFILL_TIMEOUT_SECONDS", "120"))
    try:
        logger.info("Running initial historical backfill for NIFTY...")

        df_existing = db_mgr.get_all_data("NIFTY")
        
        last_ts = None
        if not df_existing.empty:
            if "timestamp" in df_existing.columns:
                last_ts = pd.to_datetime(df_existing["timestamp"]).max()
            elif "datetime" in df_existing.columns:
                last_ts = pd.to_datetime(df_existing["datetime"]).max()
            elif isinstance(df_existing.index, pd.DatetimeIndex):
                last_ts = df_existing.index.max()
        logger.info(f"Last stored candle time -> {last_ts}")

        backfill_thread = threading.Thread(
            target=lambda: fetch_missing_history(
                market_data=md,
                db_mgr=db_mgr,
                symbol="NIFTY",
                days=30,last_ts=last_ts
            ),
            name="BackfillThread",
            daemon=True
        )
        backfill_thread.start()
        backfill_thread.join(timeout=BACKFILL_TIMEOUT)

        if backfill_thread.is_alive():
            logger.warning("Backfill still running after %s seconds, continuing...", BACKFILL_TIMEOUT)
        else:
            logger.info("Backfill finished.")

    except Exception:
        logger.exception("Error during historical fetch/backfill")

    # 2) Realtime data via WebSocket
    try:
        logger.info("Starting realtime websocket saver for NIFTY...")
        start_realtime_for_symbol("NIFTY")
        logger.info("Realtime saver started.")
    except Exception:
        logger.exception("Could not start realtime saver")

    # Start OrderManager monitor (so SL/TP checking runs)
    try:
        order_mgr.start_monitor(sleep_seconds=int(os.getenv("MONITOR_INTERVAL", "5")))
    except Exception:
        logger.exception("Failed to start OrderManager monitor")

    # 3) Start ALGORITHM ENGINE in PAPER MODE
    try:
        logger.info("Starting algorithm engine...")

        # RESET shutdown state
        _shutdown_event = threading.Event()
        _force_exit["value"] = False

        algo_thread = threading.Thread(
            target=run_algorithm,
            args=("NIFTY", "paper",1),
            daemon=True,
            name="AlgoThread-NIFTY"
        )
        algo_thread.start()

        logger.info("Algorithm engine started.")
    except Exception:
        logger.exception("Failed to start algorithm engine")

    # 4) Start Flask
    try:
        logger.info("Starting Flask app...")
        app.run(debug=True, use_reloader=False)
    finally:
        _shutdown()
        if _force_exit["value"]:
            try:
                os._exit(1)
            except Exception:
                sys.exit(1)
