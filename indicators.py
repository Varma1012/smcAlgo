# indicators.py
import pandas as pd
import numpy as np
import logging
from datetime import datetime, time as dtime, timedelta
import pytz

logger = logging.getLogger("Indicators")

# -------------------------
# Volume column helper
# -------------------------
def _get_volume_column(df):
    """
    Pick the best available volume column name.
    Preference order used here: volume_tpop, total_volume, volume
    """
    for c in ("volume_tpop", "total_volume", "volume"):
        if c in df.columns:
            return c
    return None


# =========================================================
# EMA / RSI
# =========================================================
def ema(df, period, column="close"):
    return df[column].ewm(span=period, adjust=False).mean()


def rsi(df, period=14, column="close"):
    delta = df[column].diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    rs = gain.rolling(period).mean() / loss.rolling(period).mean()
    return 100 - (100 / (1 + rs))


# =========================================================
# MACD
# =========================================================
def macd(df, fast=12, slow=26, signal=9, column="close"):
    fast_ema = ema(df, fast, column)
    slow_ema = ema(df, slow, column)

    macd_line = fast_ema - slow_ema
    signal_line = macd_line.ewm(span=signal, adjust=False).mean()
    histogram = macd_line - signal_line

    return macd_line, signal_line, histogram


# =========================================================
# ATR
# =========================================================
def atr(df, period=14):
    high_low = df["high"] - df["low"]
    high_close = np.abs(df["high"] - df["close"].shift())
    low_close = np.abs(df["low"] - df["close"].shift())

    tr = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
    return tr.rolling(period).mean()


# =========================================================
# VWAP → scalar from a dataframe (existing)
# =========================================================
def vwap(df: pd.DataFrame) -> float:
    """
    VWAP uses:
      - volume_tpop / total_volume (if exists → NIFTY merged volume)
      - volume (if normal stock)

    Returns a single VWAP value (scalar) for the given df.
    """
    try:
        vol_col = _get_volume_column(df)

        if vol_col is None:
            logger.warning("No volume column found for VWAP.")
            return float("nan")

        # defensive conversions
        df = df.copy()
        df["close"] = pd.to_numeric(df["close"], errors="coerce")
        df[vol_col] = df[vol_col].replace("", 0)
        df[vol_col] = pd.to_numeric(df[vol_col], errors="coerce")

        df_valid = df.dropna(subset=["close", vol_col])
        df_valid = df_valid[df_valid[vol_col] > 0]

        if df_valid.empty:
            logger.warning("No valid rows for VWAP calculation.")
            return float("nan")

        vwap_value = (df_valid["close"] * df_valid[vol_col]).sum() / df_valid[vol_col].sum()
        return float(vwap_value)

    except Exception as e:
        logger.error(f"VWAP error: {e}", exc_info=True)
        return float("nan")


# =========================================================
# Volume Profile
# =========================================================
def volume_profile(df, bins=20):
    vol_col = _get_volume_column(df)
    if vol_col is None:
        return None

    min_p = df["low"].min()
    max_p = df["high"].max()

    bin_edges = np.linspace(min_p, max_p, bins + 1)

    profile = df.groupby(pd.cut(df["close"], bins=bin_edges))[vol_col].sum()
    return profile


# =========================================================
# Volume Footprint
# =========================================================
def volume_footprint(df, period="1T"):
    vol_col = _get_volume_column(df)
    if vol_col is None:
        return None

    return (
        df.resample(period)
        .agg({
            "open":  "first",
            "high":  "max",
            "low":   "min",
            "close": "last",
            vol_col: "sum"
        })
        .rename(columns={vol_col: "volume"})
    )


# =========================================================
# Implied Volatility
# =========================================================
def implied_volatility(option_price, underlying_price, strike, ttm, r=0.05, option_type="call"):
    from scipy.stats import norm
    from scipy.optimize import brentq
    import numpy as np

    def bs_price(sigma):
        d1 = (np.log(underlying_price / strike) + (r + 0.5 * sigma**2) * ttm) / (sigma * np.sqrt(ttm))
        d2 = d1 - sigma * np.sqrt(ttm)

        if option_type == "call":
            return underlying_price * norm.cdf(d1) - strike * np.exp(-r * ttm) * norm.cdf(d2)
        else:
            return strike * np.exp(-r * ttm) * norm.cdf(-d2) - underlying_price * norm.cdf(-d1)

    try:
        return brentq(lambda s: bs_price(s) - option_price, 1e-6, 5)
    except:
        return np.nan


# =========================================================
# Volatility Skew
# =========================================================
def volatility_skew(iv_data):
    strikes = np.array(list(iv_data.keys()))
    ivs = np.array(list(iv_data.values()))
    return np.polyfit(strikes, ivs, 1)[0]


# =========================================================
# Open Interest
# =========================================================
def open_interest(df):
    return df["open_interest"]


# ======================================================================
# Database-aware helpers (fetch 5m from DB, aggregate to 15m, compute VWAPs)
# ======================================================================

IST = pytz.timezone("Asia/Kolkata")


def _to_ist_index(df):
    """
    Convert a datetime index to Asia/Kolkata timezone.

    ASSUMPTION: stored DB timestamps are timezone-naive UTC timestamps.
    If your DB already stores IST timestamps, you should change this function accordingly.
    """
    if df is None or df.empty:
        return df
    # Ensure index is datetime
    idx = pd.to_datetime(df.index)
    # If index is tz-aware, convert to IST
    if idx.tz is not None:
        df.index = idx.tz_convert(IST)
    else:
        # assume naive UTC -> localize UTC then convert
        df.index = idx.tz_localize("UTC").tz_convert(IST)
    # drop tz info (work with tz-naive IST timestamps) to simplify resampling/grouping
    df.index = df.index.tz_localize(None)
    return df


def _aggregate_to_15m(df):
    """
    Accepts a DataFrame with datetime index and OHLCV columns.
    Returns a 15-minute OHLCV DataFrame (volume column uses whichever available).
    """
    if df is None or df.empty:
        return pd.DataFrame()

    vol_col = _get_volume_column(df) or "volume"
    # canonicalize columns
    df = df.copy()
    df.index = pd.to_datetime(df.index)
    agg = {
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last",
        vol_col: "sum"
    }
    # in case some columns are missing assign safe defaults
    for col in ("open", "high", "low", "close"):
        if col not in df.columns:
            df[col] = np.nan
    if vol_col not in df.columns:
        df[vol_col] = 0

    df15 = df.resample("15T").agg(agg).dropna(subset=["open"])
    # ensure vol col has consistent name for downstream functions
    if vol_col != "volume_tpop":
        # keep original vol col name but allow callers to pick volume column
        pass
    return df15


def _fetch_15m_from_db(db_mgr, symbol):
    """
    Fetch all stored 5m data for symbol from DatabaseManager and return aggregated 15m DataFrame.

    NOTE: This function assumes DatabaseManager.get_all_data(symbol) returns a DataFrame
    indexed by timestamp (or with a datetime-like index). If your DB returns 'timestamp' column
    instead, adjust the DB manager or adapt here.
    """
    try:
        df = db_mgr.get_all_data(symbol)
    except Exception as e:
        logger.error(f"Failed to fetch data from DB for {symbol}: {e}", exc_info=True)
        return pd.DataFrame()

    if df is None or df.empty:
        return pd.DataFrame()

    # If get_all_data returned columns and index differently, try to normalize:
    if "timestamp" in df.columns and "datetime" not in df.columns:
        df = df.set_index("timestamp")

    # convert index to IST (internal convention used here)
    df = _to_ist_index(df)

    # aggregate to 15m
    df15 = _aggregate_to_15m(df)

    # unify the volume column name for later computation: prefer volume_tpop -> total_volume -> volume
    vol_col = _get_volume_column(df)
    if vol_col is None:
        # fallback to 'volume' if nothing else
        vol_col = "volume"
        if vol_col not in df15.columns:
            df15["volume"] = 0
    # rename preferred vol column to 'vol' for easier usage below
    if vol_col in df15.columns:
        df15 = df15.rename(columns={vol_col: "vol"})
    elif "volume" in df15.columns:
        df15 = df15.rename(columns={"volume": "vol"})
    else:
        df15["vol"] = 0

    return df15


def _market_open_close_for_date(dt_date: datetime.date):
    """
    Return market open and close datetimes (naive, in IST) for the given date.
    """
    open_dt = datetime.combine(dt_date, dtime(hour=9, minute=15))
    close_dt = datetime.combine(dt_date, dtime(hour=15, minute=30))
    return open_dt, close_dt


def vwap_session(db_mgr, symbol):
    """
    Compute VWAP for the current trading session (today) using 15-minute bars stored in DB.

    Returns:
        float (VWAP) or np.nan if not computable.

    NOTE: this function:
      - fetches stored data from db_mgr.get_all_data(symbol)
      - resamples/aggregates to 15-minute bars
      - computes VWAP from market open (09:15 IST) up to now (IST)
    """
    try:
        df15 = _fetch_15m_from_db(db_mgr, symbol)
        if df15.empty:
            logger.warning("No 15m data available for VWAP session calculation.")
            return float("nan")

        now_ist = datetime.now(IST).replace(tzinfo=None)
        today = now_ist.date()
        market_open, market_close = _market_open_close_for_date(today)

        # If current time is before market open, return NaN (no session yet)
        if now_ist < market_open:
            logger.info("Before market open — session VWAP not available.")
            return float("nan")

        # Limit df15 to today's session range
        mask = (df15.index >= market_open) & (df15.index <= now_ist)
        df_session = df15.loc[mask]

        if df_session.empty:
            logger.warning("No session bars available for VWAP computation.")
            return float("nan")

        # compute VWAP using 'vol' and 'close'
        df_session = df_session.dropna(subset=["close"])
        df_session["vol"] = pd.to_numeric(df_session["vol"].fillna(0), errors="coerce")

        df_valid = df_session[df_session["vol"] > 0]
        if df_valid.empty:
            logger.warning("Session bars have zero volume — cannot compute VWAP.")
            return float("nan")

        v = (df_valid["close"] * df_valid["vol"]).sum() / df_valid["vol"].sum()
        return float(v)

    except Exception as e:
        logger.error(f"vwap_session error: {e}", exc_info=True)
        return float("nan")


def vwap_week(db_mgr, symbol):
    """
    Compute week-to-date VWAP using 15-minute bars from DB.

    Week-to-date = Monday 00:00 (IST) up to now (IST). Only trading session bars are included
    (09:15–15:30 each trading day).

    Returns:
        float (VWAP) or np.nan if not computable.
    """
    try:
        df15 = _fetch_15m_from_db(db_mgr, symbol)
        if df15.empty:
            logger.warning("No 15m data available for VWAP week calculation.")
            return float("nan")

        now_ist = datetime.now(IST).replace(tzinfo=None)
        # find Monday of current week
        weekday = now_ist.weekday()  # Monday=0
        monday = (now_ist - timedelta(days=weekday)).date()

        # build mask: from monday's market_open through now, but only include daily session times
        week_mask = []
        # iterate each day from monday to today and collect session intervals
        cur_date = monday
        while cur_date <= now_ist.date():
            open_dt, close_dt = _market_open_close_for_date(cur_date)
            # for today's close, cap at now_ist
            end_dt = min(close_dt, now_ist) if cur_date == now_ist.date() else close_dt
            # if open_dt > end_dt then skip (e.g., future day)
            if open_dt <= end_dt:
                week_mask.append((open_dt, end_dt))
            cur_date = cur_date + timedelta(days=1)

        if not week_mask:
            logger.warning("No trading sessions in this week to compute VWAP.")
            return float("nan")

        frames = []
        for o, c in week_mask:
            frames.append(df15.loc[(df15.index >= o) & (df15.index <= c)])

        if not frames:
            logger.warning("No week-to-date session bars found.")
            return float("nan")

        df_week = pd.concat(frames)
        if df_week.empty:
            logger.warning("Week dataframe empty after concatenation.")
            return float("nan")

        df_week["vol"] = pd.to_numeric(df_week["vol"].fillna(0), errors="coerce")
        df_week = df_week.dropna(subset=["close"])
        df_valid = df_week[df_week["vol"] > 0]
        if df_valid.empty:
            logger.warning("Week bars have zero volume — cannot compute VWAP.")
            return float("nan")

        v = (df_valid["close"] * df_valid["vol"]).sum() / df_valid["vol"].sum()
        return float(v)

    except Exception as e:
        logger.error(f"vwap_week error: {e}", exc_info=True)
        return float("nan")


def vwap_from_db(db_mgr, symbol):
    """
    Convenience wrapper returning both session and week VWAPs as a dict.
    """
    return {
        "session_vwap": vwap_session(db_mgr, symbol),
        "week_vwap": vwap_week(db_mgr, symbol)
    }
