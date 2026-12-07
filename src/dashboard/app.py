"""Streamlit Stock Market Analytics Dashboard (Cloud & Local Ready).

Mirrors the 6 AWS QuickSight visuals:
1. Live Price by Symbol (KPI cards)
2. Price Trend Over Time (Line chart with 5-min and 1-hour moving averages)
3. Top Gainers vs Losers (Bar chart)
4. Volume by Symbol (Bar chart)
5. Volatility Heatmap (Symbol vs Hour)
6. Price Change Percent Table

Supports three real data sources (no synthetic/fake data):
- Cloud Object Storage Processed Parquet (AWS S3 or Cloudflare R2)
- Live Yahoo Finance (yfinance) 1-minute intraday stream
- Local Processed Parquet directory
"""

from __future__ import annotations

import io
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import altair as alt
import pandas as pd
import streamlit as st
import yfinance as yf
from dotenv import load_dotenv

from src.common.cloud import create_s3_client

load_dotenv()

DEFAULT_SYMBOLS: tuple[str, ...] = (
    "AAPL",
    "MSFT",
    "GOOGL",
    "AMZN",
    "TSLA",
    "NVDA",
    "META",
    "NFLX",
)

_HIVE_PART_RE = re.compile(r"symbol=([^/]+)/date=([^/]+)/")


def _get_setting(key: str, default: str = "") -> str:
    """Read setting from Streamlit secrets first, then environment variables."""
    try:
        if key in st.secrets:
            return str(st.secrets[key]).strip()
    except Exception:  # noqa: BLE001 - secrets file may not exist locally
        pass
    return os.getenv(key, default).strip()


def enrich_market_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Compute moving averages, volatility, and spike columns on raw OHLCV rows."""
    if df.empty:
        return df

    work = df.copy()
    work["timestamp"] = pd.to_datetime(work["timestamp"], utc=True)
    work = work.sort_values(["symbol", "timestamp"]).drop_duplicates(
        subset=["symbol", "timestamp"], keep="last"
    )

    if "price_change" not in work.columns:
        work["price_change"] = (work["close"] - work["previous_close"]).round(4)
    if "price_change_pct" not in work.columns:
        work["price_change_pct"] = (
            ((work["close"] - work["previous_close"]) / work["previous_close"]) * 100.0
        ).where(work["previous_close"] > 0, 0.0).round(4)

    if "volatility" not in work.columns:
        work["volatility"] = (work["high"] - work["low"]).round(4)
    if "is_spike" not in work.columns:
        work["is_spike"] = work["price_change_pct"].abs() > 2.0

    if "moving_avg_5min" not in work.columns or "moving_avg_1hour" not in work.columns:
        enriched_parts: list[pd.DataFrame] = []
        for _sym, group in work.groupby("symbol", sort=False):
            g = group.sort_values("timestamp").set_index("timestamp")
            g["moving_avg_5min"] = g["close"].rolling("5min", min_periods=1).mean().round(4)
            g["moving_avg_1hour"] = g["close"].rolling("60min", min_periods=1).mean().round(4)
            enriched_parts.append(g.reset_index())
        work = pd.concat(enriched_parts, ignore_index=True)

    work["date"] = work["timestamp"].dt.strftime("%Y-%m-%d")
    work["hour"] = work["timestamp"].dt.hour
    return work


@st.cache_data(ttl=25, show_spinner="Fetching live Yahoo Finance quotes...")
def load_yfinance_data(symbols: tuple[str, ...]) -> pd.DataFrame:
    """Fetch real 1-minute intraday bars and previous_close from yfinance."""
    rows: list[dict[str, Any]] = []
    for symbol in symbols:
        try:
            ticker = yf.Ticker(symbol)
            fast_info = ticker.fast_info
            prev_close = float(
                fast_info.get("previousClose")
                or fast_info.get("regularMarketPreviousClose")
                or 0.0
            )
            hist = ticker.history(period="1d", interval="1m")
            if hist is None or hist.empty:
                hist = ticker.history(period="5d", interval="1m")
            if hist is None or hist.empty:
                continue

            if prev_close <= 0:
                prev_close = float(hist.iloc[0]["Open"])

            for ts, bar in hist.iterrows():
                close_val = float(bar["Close"])
                rows.append(
                    {
                        "symbol": symbol,
                        "timestamp": pd.Timestamp(ts).tz_convert("UTC")
                        if pd.Timestamp(ts).tzinfo is not None
                        else pd.Timestamp(ts, tz="UTC"),
                        "open": round(float(bar["Open"]), 4),
                        "high": round(float(bar["High"]), 4),
                        "low": round(float(bar["Low"]), 4),
                        "close": round(close_val, 4),
                        "volume": int(bar["Volume"]) if pd.notna(bar["Volume"]) else 0,
                        "previous_close": round(prev_close, 4),
                    }
                )
        except Exception as exc:  # noqa: BLE001 - keep dashboard resilient per symbol
            st.warning(f"Could not fetch {symbol} from yfinance: {exc}")

    if not rows:
        return pd.DataFrame()
    return enrich_market_dataframe(pd.DataFrame(rows))


def load_local_parquet(local_dir: str) -> pd.DataFrame:
    """Load processed Parquet files written by ETL from local disk."""
    path = Path(local_dir)
    if not path.exists():
        return pd.DataFrame()
    df = pd.read_parquet(path)
    return enrich_market_dataframe(df)


@st.cache_data(ttl=25, show_spinner="Loading processed Parquet from S3/R2...")
def load_s3_parquet(
    bucket: str,
    prefix: str = "processed/",
    region_name: str | None = None,
    endpoint_url: str | None = None,
    access_key: str | None = None,
    secret_key: str | None = None,
) -> pd.DataFrame:
    """Download and read processed Parquet files from AWS S3 or Cloudflare R2."""
    s3 = create_s3_client(
        region_name=region_name,
        endpoint_url=endpoint_url,
        access_key=access_key,
        secret_key=secret_key,
    )
    paginator = s3.get_paginator("list_objects_v2")
    frames: list[pd.DataFrame] = []

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(".parquet"):
                continue
            response = s3.get_object(Bucket=bucket, Key=key)
            with response["Body"] as body:
                raw_bytes = body.read()
            part_df = pd.read_parquet(io.BytesIO(raw_bytes))
            match = _HIVE_PART_RE.search(key)
            if match:
                if "symbol" not in part_df.columns:
                    part_df["symbol"] = match.group(1)
                if "date" not in part_df.columns:
                    part_df["date"] = match.group(2)
            frames.append(part_df)

    if not frames:
        return pd.DataFrame()
    return enrich_market_dataframe(pd.concat(frames, ignore_index=True))


def _load_active_dataframe(
    source_mode: str,
    local_dir: str,
    s3_bucket: str,
) -> pd.DataFrame:
    """Load dataframe from the selected source with cloud secret support."""
    if source_mode == "Cloud S3 / R2 Parquet":
        try:
            df = load_s3_parquet(
                bucket=s3_bucket,
                region_name=_get_setting("AWS_REGION", "auto"),
                endpoint_url=_get_setting("S3_ENDPOINT_URL", ""),
                access_key=_get_setting("AWS_ACCESS_KEY_ID", ""),
                secret_key=_get_setting("AWS_SECRET_ACCESS_KEY", ""),
            )
            if not df.empty:
                return df
            st.info(
                f"No Parquet files found yet in `{s3_bucket}/processed/`. "
                "Showing Live Yahoo Finance quotes until your ETL writes Parquet."
            )
        except Exception as exc:  # noqa: BLE001
            st.warning(f"S3/R2 load failed ({exc}); falling back to Live Yahoo Finance.")
        return load_yfinance_data(DEFAULT_SYMBOLS)

    if source_mode == "Local Processed Parquet":
        return load_local_parquet(local_dir)

    return load_yfinance_data(DEFAULT_SYMBOLS)


def _render_visuals(
    source_mode: str,
    local_dir: str,
    s3_bucket: str,
    selected_symbols: list[str],
    selected_dates: list[str],
    hour_range: tuple[int, int],
    trend_symbol_choice: str | None,
) -> None:
    """Render all 6 dashboard visuals (supports auto-refresh fragment)."""
    raw_df = _load_active_dataframe(source_mode, local_dir, s3_bucket)
    if raw_df.empty:
        st.warning("No data available from the selected source.")
        return

    st.caption(
        f"Source: **{source_mode}** | Last Refresh: "
        f"`{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S UTC}`"
    )

    avail_syms = sorted(raw_df["symbol"].unique().tolist())
    active_syms = [s for s in selected_symbols if s in avail_syms] or avail_syms

    avail_dates = sorted(raw_df["date"].unique().tolist(), reverse=True)
    active_dates = [d for d in selected_dates if d in avail_dates] or [avail_dates[0]]

    filtered = raw_df[
        raw_df["symbol"].isin(active_syms)
        & raw_df["date"].isin(active_dates)
        & (raw_df["hour"] >= hour_range[0])
        & (raw_df["hour"] <= hour_range[1])
    ]

    if filtered.empty:
        st.info("No rows match the active filters.")
        return

    latest_per_symbol = (
        filtered.sort_values("timestamp")
        .groupby("symbol", as_index=False)
        .last()
        .sort_values("symbol")
    )

    # 1. Live Price by Symbol (KPI cards)
    st.subheader("1. Live Price by Symbol")
    cols = st.columns(min(4, max(1, len(latest_per_symbol))))
    for idx, row in enumerate(latest_per_symbol.itertuples(index=False)):
        col = cols[idx % len(cols)]
        col.metric(
            label=f"{row.symbol}",
            value=f"${row.close:,.2f}",
            delta=f"{row.price_change:+.2f} ({row.price_change_pct:+.2f}%)",
        )

    st.divider()

    # 2. Price Trend Over Time + 3. Top Gainers vs Losers
    left_col, right_col = st.columns([2, 1])

    with left_col:
        st.subheader("2. Price Trend Over Time")
        trend_options = sorted(filtered["symbol"].unique().tolist())
        default_idx = (
            trend_options.index(trend_symbol_choice)
            if trend_symbol_choice in trend_options
            else 0
        )
        trend_symbol = st.selectbox(
            "Inspect Symbol Trend",
            options=trend_options,
            index=default_idx,
        )
        sym_df = filtered[filtered["symbol"] == trend_symbol].sort_values("timestamp")
        melted = sym_df.melt(
            id_vars=["timestamp"],
            value_vars=["close", "moving_avg_5min", "moving_avg_1hour"],
            var_name="Series",
            value_name="Price",
        )
        line_chart = (
            alt.Chart(melted)
            .mark_line(strokeWidth=2)
            .encode(
                x=alt.X("timestamp:T", title="Time (UTC)"),
                y=alt.Y("Price:Q", scale=alt.Scale(zero=False), title="Price (USD)"),
                color=alt.Color("Series:N", title="Metric"),
                tooltip=["timestamp:T", "Series:N", alt.Tooltip("Price:Q", format=",.2f")],
            )
            .properties(height=340)
            .interactive()
        )
        st.altair_chart(line_chart, use_container_width=True)

    with right_col:
        st.subheader("3. Top Gainers vs Losers")
        gl_df = latest_per_symbol.sort_values("price_change_pct", ascending=False).copy()
        gl_df["Direction"] = gl_df["price_change_pct"].apply(
            lambda x: "Gainer" if x > 0 else ("Loser" if x < 0 else "Flat")
        )
        gl_chart = (
            alt.Chart(gl_df)
            .mark_bar()
            .encode(
                x=alt.X("price_change_pct:Q", title="Price Change (%)"),
                y=alt.Y("symbol:N", sort="-x", title="Symbol"),
                color=alt.Color(
                    "Direction:N",
                    scale=alt.Scale(
                        domain=["Gainer", "Loser", "Flat"],
                        range=["#16A34A", "#DC2626", "#64748B"],
                    ),
                ),
                tooltip=["symbol:N", alt.Tooltip("price_change_pct:Q", format="+.2f"), "close:Q"],
            )
            .properties(height=340)
        )
        st.altair_chart(gl_chart, use_container_width=True)

    # 4. Volume by Symbol + 5. Volatility Heatmap
    vol_col, heat_col = st.columns(2)

    with vol_col:
        st.subheader("4. Volume by Symbol")
        vol_df = (
            filtered.groupby("symbol", as_index=False)["volume"]
            .sum()
            .sort_values("volume", ascending=False)
        )
        vol_chart = (
            alt.Chart(vol_df)
            .mark_bar(color="#2563EB")
            .encode(
                x=alt.X("symbol:N", sort="-y", title="Symbol"),
                y=alt.Y("volume:Q", title="Total Volume"),
                tooltip=["symbol:N", alt.Tooltip("volume:Q", format=",")],
            )
            .properties(height=320)
        )
        st.altair_chart(vol_chart, use_container_width=True)

    with heat_col:
        st.subheader("5. Volatility Heatmap (Max High - Low)")
        heat_df = filtered.groupby(["symbol", "hour"], as_index=False)["volatility"].max()
        heat_chart = (
            alt.Chart(heat_df)
            .mark_rect()
            .encode(
                x=alt.X("hour:O", title="Hour (UTC)"),
                y=alt.Y("symbol:N", title="Symbol"),
                color=alt.Color(
                    "volatility:Q",
                    scale=alt.Scale(scheme="yelloworangered"),
                    title="Max Volatility",
                ),
                tooltip=["symbol:N", "hour:O", alt.Tooltip("volatility:Q", format=".4f")],
            )
            .properties(height=320)
        )
        st.altair_chart(heat_chart, use_container_width=True)

    # 6. Price Change Percent Table
    st.subheader("6. Price Change Percent Table")
    table_cols = [
        "symbol",
        "timestamp",
        "open",
        "high",
        "low",
        "close",
        "previous_close",
        "price_change",
        "price_change_pct",
        "moving_avg_5min",
        "moving_avg_1hour",
        "volatility",
        "is_spike",
        "volume",
    ]
    display_df = latest_per_symbol[table_cols].sort_values(
        "price_change_pct", ascending=False
    )
    st.dataframe(display_df, use_container_width=True, hide_index=True)


def render_dashboard() -> None:
    """Render the Streamlit dashboard with sidebar controls and 30s live refresh."""
    st.set_page_config(
        page_title="Real-Time Stock Market Analytics",
        page_icon="📈",
        layout="wide",
    )

    st.title("Real-Time Stock Market Kafka Analytics")

    has_cloud_creds = bool(
        _get_setting("S3_PROCESSED_BUCKET") and _get_setting("AWS_ACCESS_KEY_ID")
    )
    source_options = [
        "Live Yahoo Finance (yfinance)",
        "Cloud S3 / R2 Parquet",
        "Local Processed Parquet",
    ]
    default_source_idx = 1 if has_cloud_creds else 0

    with st.sidebar:
        st.header("Data Source & Filters")
        source_mode = st.radio("Source", options=source_options, index=default_source_idx)
        auto_refresh = st.toggle("Live Auto-Refresh (30s)", value=True)

        local_dir = _get_setting("LOCAL_PROCESSED_DIR", "data/processed")
        s3_bucket = _get_setting("S3_PROCESSED_BUCKET", "stock-market-pipeline-processed-dev")

        if source_mode == "Local Processed Parquet":
            local_dir = st.text_input("Local Parquet Directory", value=local_dir)
        elif source_mode == "Cloud S3 / R2 Parquet":
            s3_bucket = st.text_input("S3 / R2 Processed Bucket", value=s3_bucket)

        if st.button("Refresh Now"):
            load_yfinance_data.clear()
            load_s3_parquet.clear()

        preview_df = _load_active_dataframe(source_mode, local_dir, s3_bucket)
        avail_symbols = (
            sorted(preview_df["symbol"].unique().tolist())
            if not preview_df.empty
            else list(DEFAULT_SYMBOLS)
        )
        avail_dates = (
            sorted(preview_df["date"].unique().tolist(), reverse=True)
            if not preview_df.empty
            else [datetime.now(timezone.utc).strftime("%Y-%m-%d")]
        )

        selected_symbols = st.multiselect("Symbols", options=avail_symbols, default=avail_symbols)
        selected_dates = st.multiselect("Date", options=avail_dates, default=[avail_dates[0]])
        hour_range = st.slider("Hour (UTC)", min_value=0, max_value=23, value=(0, 23))

    if auto_refresh and hasattr(st, "fragment"):
        @st.fragment(run_every=30)
        def _live_body() -> None:
            _render_visuals(
                source_mode=source_mode,
                local_dir=local_dir,
                s3_bucket=s3_bucket,
                selected_symbols=selected_symbols,
                selected_dates=selected_dates,
                hour_range=hour_range,
                trend_symbol_choice=None,
            )

        _live_body()
    else:
        _render_visuals(
            source_mode=source_mode,
            local_dir=local_dir,
            s3_bucket=s3_bucket,
            selected_symbols=selected_symbols,
            selected_dates=selected_dates,
            hour_range=hour_range,
            trend_symbol_choice=None,
        )


if __name__ == "__main__":
    render_dashboard()
