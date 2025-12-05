import pandas as pd
from indicators import ema, rsi, macd, atr, vwap
import logging

logger = logging.getLogger("Algorithm")


# ============================================================
# TIMEFRAME AGGREGATION (5m → ANY TF)
# ============================================================
def aggregate_timeframe(df, tf):
    df = df.copy()

    # ---- Ensure datetime index exists ----
    if "datetime" in df.columns:
        df["datetime"] = pd.to_datetime(df["datetime"], errors="coerce")
        df = df.set_index("datetime")
    else:
        print("❌ ERROR: No 'datetime' column found in DF")
        print("Available columns:", df.columns.tolist())
        return df   # return without failing

    # ---- Detect available volume column ----
    volume_col = None
    for col in ["volume", "fut_volume", "volume_tpop"]:
        if col in df.columns:
            volume_col = col
            break

    # ---- If no volume column, create dummy ----
    if volume_col is None:
        print("⚠️ No volume column found. Adding volume=0")
        df["volume"] = 0
        volume_col = "volume"
    else:
        print(f"✅ Using volume column: {volume_col}")

    # ---- Print columns so you can check ----
    print("📌 DF Columns before resample:", df.columns.tolist())

    # ---- Resample ----
    out = (
        df.resample(tf).agg({
            "open": "first",
            "high": "max",
            "low": "min",
            "close": "last",
            volume_col: "sum",
        })
        .rename(columns={volume_col: "volume"})
        .dropna()
    )

    # ---- Print few rows so you can inspect ----
    print("📌 Aggregated DF sample:")
    print(out.head())

    return out




# ============================================================
# SESSION VWAP (TODAY ONLY)
# ============================================================
def session_vwap(df):
    """
    VWAP from today's open only.
    """
    today = df.index[-1].date()
    df_today = df[df.index.date == today]

    if df_today.empty:
        return float("nan")

    return vwap(df_today)


# ============================================================
# WEEKLY VWAP (MONDAY → NOW)
# ============================================================
def weekly_vwap(df):
    """
    VWAP from start of week (Monday) to latest candle.
    """
    week_start = df.index[-1] - pd.Timedelta(days=df.index[-1].weekday())
    df_week = df[df.index >= week_start]

    if df_week.empty:
        return float("nan")

    return vwap(df_week)


# ============================================================
# MAIN STRATEGY
# ============================================================
def trading_signal(df_5m):
    """
    Converts 5m → 15m, applies VWAP High Accuracy Strategy:
    - Trend: price above or below session + weekly vwap
    - Pullback: price pulls into VWAP deviation zone
    - Breakout: close > high[1] or close < low[1]
    - Includes ATR-based SL and TP
    """

    # -------------------------------------------
    # 1) Aggregate 5m → 15m
    # -------------------------------------------
    df = aggregate_timeframe(df_5m, "15min")

    if len(df) < 30:
        return {"signal": "HOLD", "stop_loss": None, "take_profit": None}

    # -------------------------------------------
    # 2) Indicators
    # -------------------------------------------
    df["atr"] = atr(df)

    # Session VWAP (your helper)
    vwap_sess = session_vwap(df)
    # Weekly VWAP (your helper)
    vwap_week = weekly_vwap(df)

    # Deviation bands like PineScript (STDEV 20)
    df["stdev20"] = df["close"].rolling(20).std()
    dev = df["stdev20"].iloc[-1]

    upper_band = vwap_sess + 2 * dev
    lower_band = vwap_sess - 2 * dev

    last = df.iloc[-1]
    prev = df.iloc[-2]

    price = last["close"]

    # -------------------------------------------
    # 3) Trend Conditions (same as PineScript)
    # -------------------------------------------
    bull_trend = price > vwap_sess and vwap_sess > vwap_week
    bear_trend = price < vwap_sess and vwap_sess < vwap_week

    # -------------------------------------------
    # 4) Pullback Conditions (same as PineScript)
    # -------------------------------------------
    pullback_long = last["low"] <= vwap_sess and last["low"] >= lower_band
    pullback_short = last["high"] >= vwap_sess and last["high"] <= upper_band

    # -------------------------------------------
    # 5) Breakout Confirmation (same as PineScript)
    # -------------------------------------------
    long_confirm = price > prev["high"]      # close > high[1]
    short_confirm = price < prev["low"]      # close < low[1]

    # -------------------------------------------
    # 6) Final BUY / SELL signals
    # -------------------------------------------
    buy_signal = bull_trend and pullback_long and long_confirm
    sell_signal = bear_trend and pullback_short and short_confirm

    # -------------------------------------------
    # 7) ATR Stop-loss and Take-profit
    # -------------------------------------------
    atr_value = last["atr"]

    if buy_signal:
        stop_loss = price - atr_value
        take_profit = price + 2 * atr_value
        signal = "BUY"

    elif sell_signal:
        stop_loss = price + atr_value
        take_profit = price - 2 * atr_value
        signal = "SELL"

    else:
        signal = "BUY"
        stop_loss = None
        take_profit = None

    # -------------------------------------------
    # 8) Final response
    # -------------------------------------------
    return {
        "signal": signal,
        "stop_loss": float(stop_loss) if stop_loss else None,
        "take_profit": float(take_profit) if take_profit else None,
        "session_vwap": float(vwap_sess),
        "weekly_vwap": float(vwap_week),
        "last_price": float(price),
        "upper_band": float(upper_band),
        "lower_band": float(lower_band),
    }
