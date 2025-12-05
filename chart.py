# chart.py
from bokeh.plotting import figure
from bokeh.models import ColumnDataSource, HoverTool, Arrow, NormalHead
from bokeh.embed import components
import pandas as pd
import numpy as np
import hashlib

CANDLE_WIDTH_MS = {
    "1 Minute": 60_000,
    "5 Minutes": 5 * 60_000,
    "15 Minutes": 15 * 60_000,
    "30 Minutes": 30 * 60_000,
    "1 Hour": 60 * 60_000,
}

chart_cache = {}


# =====================================================
# SAFE SANITIZER (NO KEYERRORS EVEN IF COLUMNS MISSING)
# =====================================================
def _sanitize_df(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df.columns = [c.lower() for c in df.columns]

    # Fix datetime
    if "datetime" in df.columns:
        df["datetime"] = pd.to_datetime(df["datetime"], errors="coerce")
    elif "date" in df.columns:
        df["datetime"] = pd.to_datetime(df["date"], errors="coerce")
    else:
        try:
            df["datetime"] = pd.to_datetime(df.index)
        except Exception:
            df["datetime"] = pd.NaT

    # Ensure OHLC exist
    for col in ("open", "high", "low", "close"):
        if col not in df.columns:
            df[col] = np.nan
        df[col] = pd.to_numeric(df[col], errors="coerce").ffill().bfill()

    # Ensure volume-like columns exist
    for col in ("volume", "fut_volume", "tpop_volume"):
        if col not in df.columns:
            df[col] = 0
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    df = df.sort_values("datetime").reset_index(drop=True)
    return df


# =====================================================
# MAIN CHART CREATOR
# =====================================================
def create_bokeh_chart(df: pd.DataFrame, timeframe_label: str, symbol: str):

    df = _sanitize_df(df).tail(300).reset_index(drop=True)

    # hashing for caching
    df_hash = hashlib.md5(pd.util.hash_pandas_object(df, index=True).values).hexdigest()
    cache_key = f"{symbol}_{timeframe_label}"

    if cache_key in chart_cache and chart_cache[cache_key]["df_hash"] == df_hash:
        return (
            chart_cache[cache_key]["p"],
            df,
            chart_cache[cache_key]["x_axis"],
            chart_cache[cache_key]["script"],
            chart_cache[cache_key]["div"],
        )

    # =========================================
    # VOLUME PRIORITY LOGIC (SAFE)
    # volume → fut_volume → tpop_volume
    # =========================================
    if "volume" in df.columns and df["volume"].sum() > 0:
        df["final_volume"] = df["volume"]
    elif "fut_volume" in df.columns and df["fut_volume"].sum() > 0:
        df["final_volume"] = df["fut_volume"]
    elif "tpop_volume" in df.columns and df["tpop_volume"].sum() > 0:
        df["final_volume"] = df["tpop_volume"]
    else:
        df["final_volume"] = 0

    # mark candle direction
    df["inc"] = df["close"] > df["open"]
    df["dec"] = ~df["inc"]

    intraday = timeframe_label in ["1 Minute", "5 Minutes", "15 Minutes", "30 Minutes", "1 Hour"]

    # =========================================
    # X-axis handling
    # =========================================
    if intraday:
        df["x"] = list(range(len(df)))
        df["date"] = df["datetime"]
        x_axis = "x"

        p = figure(
            x_range=(df["x"].min() - 1, df["x"].max() + 1),
            width=1100,
            height=550,
            tools="pan,wheel_zoom,box_zoom,reset,save",
            toolbar_location="right"
        )
        width = 0.7

    else:
        df["date"] = df["datetime"]
        x_axis = "date"

        p = figure(
            x_axis_type="datetime",
            width=1100,
            height=550,
            tools="pan,wheel_zoom,box_zoom,reset,save",
            toolbar_location="right"
        )
        width = CANDLE_WIDTH_MS.get(timeframe_label, 60_000)

    inc_cds = ColumnDataSource(df[df["inc"]])
    dec_cds = ColumnDataSource(df[df["dec"]])

    # wicks
    p.segment(x_axis, "high", x_axis, "low", color="black", source=inc_cds)
    p.segment(x_axis, "high", x_axis, "low", color="black", source=dec_cds)

    # candles
    p.vbar(x_axis, width=width, top="close", bottom="open",
           fill_color="#00FF00", line_color="black", source=inc_cds)

    p.vbar(x_axis, width=width, top="open", bottom="close",
           fill_color="#FF3333", line_color="black", source=dec_cds)

    # hover
    hover = HoverTool(
        tooltips=[
            ("Date", "@date{%F %H:%M:%S}"),
            ("Open", "@open{0.2f}"),
            ("High", "@high{0.2f}"),
            ("Low", "@low{0.2f}"),
            ("Close", "@close{0.2f}"),
            ("Volume", "@final_volume{0.0f}")
        ],
        formatters={"@date": "datetime"},
        mode="vline"
    )
    p.add_tools(hover)

    script, div = components(p)

    p.grid.grid_line_alpha = 0.3
    p.outline_line_alpha = 0.6

    # cache it
    chart_cache[cache_key] = {
        "p": p,
        "x_axis": x_axis,
        "script": script,
        "div": div,
        "df_hash": df_hash,
    }

    return p, df, x_axis, script, div


# =====================================================
# SIGNAL DRAWING
# =====================================================
def update_signals(p, signals_df, x_axis):

    for _, r in signals_df.iterrows():

        x_val = r.get(x_axis, r.get("x", r.get("date", r.get("datetime", None))))

        if r.get("Signal") == "BUY":
            p.add_layout(Arrow(
                end=NormalHead(fill_color="green", size=12),
                x_start=x_val,
                y_start=r.get("low", 0) * 0.99,
                x_end=x_val,
                y_end=r.get("low", 0)
            ))

        elif r.get("Signal") == "SELL":
            p.add_layout(Arrow(
                end=NormalHead(fill_color="red", size=12),
                x_start=x_val,
                y_start=r.get("high", 0) * 1.01,
                x_end=x_val,
                y_end=r.get("high", 0)
            ))

        if pd.notna(r.get("stop_loss")):
            p.circle(x=x_val, y=r["stop_loss"], size=6, color="red")

        if pd.notna(r.get("take_profit")):
            p.circle(x=x_val, y=r["take_profit"], size=6, color="green")

    script, div = components(p)
    return script, div
