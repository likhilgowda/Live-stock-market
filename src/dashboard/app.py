"""Trading-Terminal Stock Market Analytics Dashboard (Streamlit Cloud & Local Ready).

Full dark electronic trading desk UI featuring:
- Live top market tape across 8 equities (bull green / bear crimson)
- 1. Live Price Watchlist Cards (day-range bar, delta, spike badge, volume)
- 2. Interactive OHLC Candlestick Chart + 5m/1h Moving Averages + Synced Volume
- 3. Top Gainers vs Losers (diverging bull/bear horizontal bars)
- 4. Order Flow Volume by Symbol (direction-colored bars)
- 5. Intraday Volatility Matrix Heatmap (Symbol vs UTC Hour)
- 6. Market Scanner & MA Crossover Table

Supports three real data sources (no synthetic/fake data):
- Live Yahoo Finance (yfinance) 1-minute intraday stream (works out-of-the-box)
- Cloud Object Storage Processed Parquet (AWS S3 or Cloudflare R2 via st.secrets/env)
- Local Processed Parquet directory
"""

from __future__ import annotations

import html
import io
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Ensure repo root is on sys.path on Streamlit Community Cloud
_PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
import yfinance as yf
from dotenv import load_dotenv
from plotly.subplots import make_subplots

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

BULL_GREEN = "#00E676"
BEAR_RED = "#FF3B5C"
AMBER_WARN = "#FFB020"
CYAN_MA = "#38BDF8"
BG_DARK = "#070B12"
CARD_BG = "#0D1420"
GRID_COLOR = "rgba(148, 163, 184, 0.12)"
TEXT_PRIMARY = "#E6EDF7"
TEXT_MUTED = "#8B9BB4"

_HIVE_PART_RE = re.compile(r"symbol=([^/]+)/date=([^/]+)/")


def _get_setting(key: str, default: str = "") -> str:
    """Read non-empty setting from Streamlit secrets first, then environment variables."""
    try:
        if key in st.secrets:
            val = str(st.secrets[key]).strip()
            if val:
                return val
    except Exception:  # noqa: BLE001 - secrets file may not exist locally
        pass
    val = os.getenv(key, "").strip()
    return val or default


def _inject_terminal_styles() -> None:
    """Apply dark electronic trading desk CSS and typography."""
    st.markdown(
        """
        <style>
        @import url('https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;600;700&family=Space+Grotesk:wght@500;600;700&display=swap');

        :root {
            --bg-canvas: #070B12;
            --bg-panel: #0D1420;
            --border-hairline: #1B2638;
            --bull: #00E676;
            --bear: #FF3B5C;
            --amber: #FFB020;
            --cyan: #38BDF8;
            --text-main: #E6EDF7;
            --text-muted: #8B9BB4;
        }

        .stApp {
            background: radial-gradient(circle at 12% 0%, rgba(0, 230, 118, 0.05), transparent 36%),
                        radial-gradient(circle at 88% 0%, rgba(255, 59, 92, 0.05), transparent 36%),
                        var(--bg-canvas);
            color: var(--text-main);
            font-family: 'Space Grotesk', sans-serif;
        }

        [data-testid="stSidebar"] {
            background-color: #0A101B;
            border-right: 1px solid var(--border-hairline);
        }

        .terminal-header {
            display: flex;
            flex-wrap: wrap;
            justify-content: space-between;
            align-items: center;
            padding: 12px 18px;
            background: var(--bg-panel);
            border: 1px solid var(--border-hairline);
            border-radius: 10px;
            margin-bottom: 12px;
        }

        .terminal-title {
            font-size: 1.45rem;
            font-weight: 700;
            letter-spacing: -0.02em;
            color: var(--text-main);
            margin: 0;
        }

        .live-pill {
            display: inline-flex;
            align-items: center;
            gap: 8px;
            padding: 5px 12px;
            border-radius: 999px;
            background: rgba(0, 230, 118, 0.12);
            border: 1px solid rgba(0, 230, 118, 0.35);
            color: var(--bull);
            font-family: 'JetBrains Mono', monospace;
            font-size: 0.78rem;
            font-weight: 600;
        }

        .live-dot {
            width: 8px;
            height: 8px;
            border-radius: 50%;
            background: var(--bull);
            box-shadow: 0 0 8px var(--bull);
            animation: pulse-live 1.6s infinite;
        }

        @keyframes pulse-live {
            0%, 100% { opacity: 1; transform: scale(1); }
            50% { opacity: 0.4; transform: scale(0.85); }
        }

        .ticker-tape {
            display: flex;
            flex-wrap: wrap;
            gap: 8px;
            padding: 8px 12px;
            background: #090F1A;
            border: 1px solid var(--border-hairline);
            border-radius: 8px;
            margin-bottom: 14px;
            font-family: 'JetBrains Mono', monospace;
            font-size: 0.8rem;
        }

        .tape-item {
            display: inline-flex;
            align-items: center;
            gap: 6px;
            padding: 4px 10px;
            border-radius: 6px;
            background: rgba(255, 255, 255, 0.02);
            border: 1px solid rgba(255, 255, 255, 0.05);
        }

        .trade-card {
            background: var(--bg-panel);
            border: 1px solid var(--border-hairline);
            border-radius: 10px;
            padding: 12px 14px;
            margin-bottom: 10px;
            transition: border-color 0.2s ease;
        }

        .trade-card.bull {
            border-top: 2px solid var(--bull);
        }

        .trade-card.bear {
            border-top: 2px solid var(--bear);
        }

        .card-top {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 4px;
        }

        .card-sym {
            font-family: 'Space Grotesk', sans-serif;
            font-weight: 700;
            font-size: 0.98rem;
            color: var(--text-main);
        }

        .spike-badge {
            font-family: 'JetBrains Mono', monospace;
            font-size: 0.66rem;
            font-weight: 700;
            padding: 2px 6px;
            border-radius: 4px;
            background: rgba(255, 176, 32, 0.16);
            color: var(--amber);
            border: 1px solid rgba(255, 176, 32, 0.45);
        }

        .card-price {
            font-family: 'JetBrains Mono', monospace;
            font-size: 1.45rem;
            font-weight: 700;
            color: var(--text-main);
            line-height: 1.2;
        }

        .card-delta {
            font-family: 'JetBrains Mono', monospace;
            font-size: 0.82rem;
            font-weight: 600;
            margin-top: 3px;
        }

        .bull-text { color: var(--bull); }
        .bear-text { color: var(--bear); }

        .range-bar-bg {
            width: 100%;
            height: 4px;
            background: #1B2638;
            border-radius: 2px;
            margin-top: 8px;
            overflow: hidden;
        }

        .range-bar-fill {
            height: 100%;
            border-radius: 2px;
        }

        .card-meta {
            display: flex;
            justify-content: space-between;
            margin-top: 6px;
            font-family: 'JetBrains Mono', monospace;
            font-size: 0.7rem;
            color: var(--text-muted);
        }

        .section-label {
            font-family: 'JetBrains Mono', monospace;
            font-size: 0.85rem;
            font-weight: 700;
            letter-spacing: 0.06em;
            text-transform: uppercase;
            color: var(--text-muted);
            margin: 10px 0 6px 0;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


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


@st.cache_data(ttl=25, show_spinner="Syncing live market feed...")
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
        except Exception as exc:  # noqa: BLE001
            st.warning(f"Feed warning for {symbol}: {exc}")

    if not rows:
        return pd.DataFrame()
    return enrich_market_dataframe(pd.DataFrame(rows))


def load_local_parquet(local_dir: str) -> pd.DataFrame:
    """Load processed Parquet files written by ETL from local disk."""
    if not local_dir or not local_dir.strip():
        return pd.DataFrame()
    path = Path(local_dir.strip())
    if not path.exists() or not path.is_dir():
        return pd.DataFrame()

    parquet_files = sorted(path.rglob("*.parquet"))
    if not parquet_files:
        return pd.DataFrame()

    frames: list[pd.DataFrame] = []
    for pq_file in parquet_files:
        part_df = pd.read_parquet(pq_file)
        match = _HIVE_PART_RE.search(pq_file.as_posix())
        if match:
            if "symbol" not in part_df.columns:
                part_df["symbol"] = match.group(1)
            if "date" not in part_df.columns:
                part_df["date"] = match.group(2)
        frames.append(part_df)

    return enrich_market_dataframe(pd.concat(frames, ignore_index=True))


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
                f"No Parquet files yet in `{s3_bucket}/processed/` — streaming Live Yahoo Finance feed."
            )
        except Exception as exc:  # noqa: BLE001
            st.warning(f"S3/R2 unavailable ({exc}); streaming Live Yahoo Finance feed.")
        return load_yfinance_data(DEFAULT_SYMBOLS)

    if source_mode == "Local Processed Parquet":
        df = load_local_parquet(local_dir)
        if not df.empty:
            return df
        st.info(
            f"No Parquet files found yet in `{local_dir}`. "
            "Run `python -m src.glue.transform_stocks --RAW_S3_PATH data/raw --PROCESSED_S3_PATH data/processed` "
            "or switch to **Live Yahoo Finance (yfinance)**."
        )
        return pd.DataFrame()

    return load_yfinance_data(DEFAULT_SYMBOLS)


def _format_volume(vol: int) -> str:
    """Format volume compactly (e.g. 12.4M, 420K)."""
    if vol >= 1_000_000:
        return f"{vol / 1_000_000:.2f}M"
    if vol >= 1_000:
        return f"{vol / 1_000:.1f}K"
    return str(vol)


def _render_ticker_tape(latest_df: pd.DataFrame) -> None:
    """Render top live market tape with bull/bear prices."""
    items: list[str] = []
    for row in latest_df.itertuples(index=False):
        sym = html.escape(str(row.symbol))
        is_up = float(row.price_change_pct) >= 0
        cls = "bull-text" if is_up else "bear-text"
        arrow = "▲" if is_up else "▼"
        items.append(
            f"<span class='tape-item'>"
            f"<strong>{sym}</strong> "
            f"<span>${row.close:,.2f}</span> "
            f"<span class='{cls}'>{arrow} {row.price_change_pct:+.2f}%</span>"
            f"</span>"
        )
    st.markdown(f"<div class='ticker-tape'>{''.join(items)}</div>", unsafe_allow_html=True)


def _render_watchlist_cards(latest_df: pd.DataFrame, filtered_df: pd.DataFrame) -> None:
    """Render 8-symbol red/green trading terminal watchlist cards."""
    day_bounds = (
        filtered_df.groupby("symbol")
        .agg(day_low=("low", "min"), day_high=("high", "max"), day_vol=("volume", "sum"))
        .to_dict("index")
    )

    cols = st.columns(4)
    for idx, row in enumerate(latest_df.itertuples(index=False)):
        sym = str(row.symbol)
        is_up = float(row.price_change_pct) >= 0
        card_cls = "bull" if is_up else "bear"
        text_cls = "bull-text" if is_up else "bear-text"
        bar_color = BULL_GREEN if is_up else BEAR_RED
        arrow = "▲" if is_up else "▼"

        bounds = day_bounds.get(sym, {"day_low": row.low, "day_high": row.high, "day_vol": row.volume})
        span = max(1e-6, float(bounds["day_high"]) - float(bounds["day_low"]))
        pos_pct = min(100.0, max(4.0, ((float(row.close) - float(bounds["day_low"])) / span) * 100.0))
        spike_html = "<span class='spike-badge'>SPIKE</span>" if bool(row.is_spike) else ""

        card_html = (
            f"<div class='trade-card {card_cls}'>"
            f"<div class='card-top'><span class='card-sym'>{html.escape(sym)}</span>{spike_html}</div>"
            f"<div class='card-price'>${row.close:,.2f}</div>"
            f"<div class='card-delta {text_cls}'>{arrow} {row.price_change:+.2f} ({row.price_change_pct:+.2f}%)</div>"
            f"<div class='range-bar-bg'><div class='range-bar-fill' style='width:{pos_pct:.1f}%; background:{bar_color};'></div></div>"
            f"<div class='card-meta'><span>L ${bounds['day_low']:,.2f} · H ${bounds['day_high']:,.2f}</span>"
            f"<span>VOL {_format_volume(int(bounds['day_vol']))}</span></div>"
            f"</div>"
        )
        cols[idx % 4].markdown(card_html, unsafe_allow_html=True)


def _resample_candles(sym_df: pd.DataFrame, timeframe: str) -> pd.DataFrame:
    """Optionally aggregate 1m bars into 5m OHLCV candles."""
    if timeframe != "5m" or sym_df.empty:
        return sym_df
    work = sym_df.set_index("timestamp").resample("5min").agg(
        {
            "open": "first",
            "high": "max",
            "low": "min",
            "close": "last",
            "volume": "sum",
            "previous_close": "last",
            "moving_avg_5min": "last",
            "moving_avg_1hour": "last",
        }
    ).dropna(subset=["open", "close"])
    return work.reset_index()


def _build_candlestick_figure(
    sym_df: pd.DataFrame,
    symbol: str,
    show_ma5: bool,
    show_ma1h: bool,
) -> go.Figure:
    """Create a TradingView-style OHLC candlestick + volume subplot figure."""
    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.04,
        row_heights=[0.74, 0.26],
    )

    fig.add_trace(
        go.Candlestick(
            x=sym_df["timestamp"],
            open=sym_df["open"],
            high=sym_df["high"],
            low=sym_df["low"],
            close=sym_df["close"],
            name=symbol,
            increasing_line_color=BULL_GREEN,
            increasing_fillcolor="rgba(0, 230, 118, 0.78)",
            decreasing_line_color=BEAR_RED,
            decreasing_fillcolor="rgba(255, 59, 92, 0.78)",
        ),
        row=1,
        col=1,
    )

    if show_ma5:
        fig.add_trace(
            go.Scatter(
                x=sym_df["timestamp"],
                y=sym_df["moving_avg_5min"],
                mode="lines",
                name="MA 5m",
                line={"color": AMBER_WARN, "width": 1.7},
            ),
            row=1,
            col=1,
        )

    if show_ma1h:
        fig.add_trace(
            go.Scatter(
                x=sym_df["timestamp"],
                y=sym_df["moving_avg_1hour"],
                mode="lines",
                name="MA 1h",
                line={"color": CYAN_MA, "width": 1.9},
            ),
            row=1,
            col=1,
        )

    prev_close = float(sym_df["previous_close"].iloc[-1])
    if prev_close > 0:
        fig.add_hline(
            y=prev_close,
            line_dash="dot",
            line_color="rgba(139, 155, 180, 0.55)",
            annotation_text=f"Prev Close ${prev_close:,.2f}",
            annotation_position="top left",
            annotation_font={"color": TEXT_MUTED, "size": 11},
            row=1,
            col=1,
        )

    vol_colors = [
        "rgba(0, 230, 118, 0.65)" if c >= o else "rgba(255, 59, 92, 0.65)"
        for o, c in zip(sym_df["open"], sym_df["close"])
    ]
    fig.add_trace(
        go.Bar(
            x=sym_df["timestamp"],
            y=sym_df["volume"],
            name="Volume",
            marker_color=vol_colors,
            showlegend=False,
        ),
        row=2,
        col=1,
    )

    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor=CARD_BG,
        plot_bgcolor=BG_DARK,
        height=490,
        margin={"l": 12, "r": 12, "t": 36, "b": 10},
        hovermode="x unified",
        xaxis_rangeslider_visible=False,
        legend={
            "orientation": "h",
            "yanchor": "bottom",
            "y": 1.02,
            "xanchor": "left",
            "x": 0.0,
            "font": {"family": "JetBrains Mono, monospace", "size": 11},
        },
        font={"family": "JetBrains Mono, monospace", "color": TEXT_PRIMARY},
    )
    fig.update_xaxes(
        gridcolor=GRID_COLOR,
        showspikes=True,
        spikecolor="rgba(230, 237, 247, 0.35)",
        spikethickness=1,
    )
    fig.update_yaxes(gridcolor=GRID_COLOR, side="right")
    fig.update_yaxes(title_text="USD", row=1, col=1)
    fig.update_yaxes(title_text="Vol", row=2, col=1)
    return fig


def _render_visuals(
    source_mode: str,
    local_dir: str,
    s3_bucket: str,
    selected_symbols: list[str],
    selected_dates: list[str],
    hour_range: tuple[int, int],
    candle_timeframe: str,
    show_ma5: bool,
    show_ma1h: bool,
) -> None:
    """Render all 6 trading terminal visuals."""
    raw_df = _load_active_dataframe(source_mode, local_dir, s3_bucket)
    if raw_df.empty:
        st.warning("No market data available from the selected source.")
        return

    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    st.markdown(
        f"""
        <div class="terminal-header">
            <div>
                <div class="terminal-title">EQUITY STREAM TERMINAL</div>
                <div style="color:#8B9BB4; font-size:0.82rem; font-family:'JetBrains Mono', monospace;">
                    FEED: {html.escape(source_mode)} · KAFKA TOPIC: stock-market-data · {now_utc}
                </div>
            </div>
            <div class="live-pill"><span class="live-dot"></span>LIVE MARKET · 30S POLL</div>
        </div>
        """,
        unsafe_allow_html=True,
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
        st.info("No bars match the active filters.")
        return

    latest_per_symbol = (
        filtered.sort_values("timestamp")
        .groupby("symbol", as_index=False)
        .last()
        .sort_values("symbol")
    )

    _render_ticker_tape(latest_per_symbol)

    # 1. Live Price Watchlist Cards
    st.markdown("<div class='section-label'>1 // Live Watchlist (Bull / Bear Pulse)</div>", unsafe_allow_html=True)
    _render_watchlist_cards(latest_per_symbol, filtered)

    # 2. Candlestick Trading Chart + 3. Top Gainers vs Losers
    chart_col, gl_col = st.columns([2.2, 1])

    with chart_col:
        st.markdown("<div class='section-label'>2 // Intraday Candlestick & Moving Averages</div>", unsafe_allow_html=True)
        trend_options = sorted(filtered["symbol"].unique().tolist())
        trend_symbol = st.selectbox(
            "Active Ticker",
            options=trend_options,
            index=0,
            label_visibility="collapsed",
        )
        sym_df = filtered[filtered["symbol"] == trend_symbol].sort_values("timestamp")
        candle_df = _resample_candles(sym_df, candle_timeframe)
        candle_fig = _build_candlestick_figure(candle_df, trend_symbol, show_ma5, show_ma1h)
        st.plotly_chart(candle_fig, use_container_width=True)

    with gl_col:
        st.markdown("<div class='section-label'>3 // Gainers vs Losers (%)</div>", unsafe_allow_html=True)
        gl_df = latest_per_symbol.sort_values("price_change_pct", ascending=True)
        gl_colors = [BULL_GREEN if val >= 0 else BEAR_RED for val in gl_df["price_change_pct"]]
        gl_fig = go.Figure(
            go.Bar(
                x=gl_df["price_change_pct"],
                y=gl_df["symbol"],
                orientation="h",
                marker_color=gl_colors,
                text=[f"{v:+.2f}%" for v in gl_df["price_change_pct"]],
                textposition="outside",
                textfont={"family": "JetBrains Mono, monospace", "size": 11},
            )
        )
        gl_fig.add_vline(x=0, line_color="rgba(230,237,247,0.3)", line_width=1)
        gl_fig.update_layout(
            template="plotly_dark",
            paper_bgcolor=CARD_BG,
            plot_bgcolor=BG_DARK,
            height=490,
            margin={"l": 12, "r": 40, "t": 36, "b": 16},
            xaxis={"title": "% Change vs Prev Close", "gridcolor": GRID_COLOR, "zeroline": False},
            yaxis={"title": "", "gridcolor": GRID_COLOR},
            font={"family": "JetBrains Mono, monospace", "color": TEXT_PRIMARY},
        )
        st.plotly_chart(gl_fig, use_container_width=True)

    # 4. Volume by Symbol + 5. Volatility Heatmap
    vol_col, heat_col = st.columns(2)

    with vol_col:
        st.markdown("<div class='section-label'>4 // Session Volume by Symbol</div>", unsafe_allow_html=True)
        vol_df = (
            filtered.groupby("symbol", as_index=False)["volume"]
            .sum()
            .merge(latest_per_symbol[["symbol", "price_change_pct"]], on="symbol", how="left")
            .sort_values("volume", ascending=False)
        )
        vol_bar_colors = [BULL_GREEN if p >= 0 else BEAR_RED for p in vol_df["price_change_pct"]]
        vol_fig = go.Figure(
            go.Bar(
                x=vol_df["symbol"],
                y=vol_df["volume"],
                marker_color=vol_bar_colors,
                text=[_format_volume(int(v)) for v in vol_df["volume"]],
                textposition="outside",
            )
        )
        vol_fig.update_layout(
            template="plotly_dark",
            paper_bgcolor=CARD_BG,
            plot_bgcolor=BG_DARK,
            height=340,
            margin={"l": 12, "r": 12, "t": 24, "b": 12},
            xaxis={"gridcolor": GRID_COLOR},
            yaxis={"title": "Shares Traded", "gridcolor": GRID_COLOR},
            font={"family": "JetBrains Mono, monospace", "color": TEXT_PRIMARY},
        )
        st.plotly_chart(vol_fig, use_container_width=True)

    with heat_col:
        st.markdown("<div class='section-label'>5 // Intraday Volatility Matrix (High - Low)</div>", unsafe_allow_html=True)
        heat_pivot = (
            filtered.groupby(["symbol", "hour"], as_index=False)["volatility"]
            .max()
            .pivot(index="symbol", columns="hour", values="volatility")
            .fillna(0.0)
        )
        heat_fig = go.Figure(
            go.Heatmap(
                z=heat_pivot.values,
                x=[f"{int(h):02d}:00" for h in heat_pivot.columns],
                y=heat_pivot.index.tolist(),
                colorscale=[
                    [0.0, "#0F172A"],
                    [0.45, "#00E676"],
                    [0.75, "#FFB020"],
                    [1.0, "#FF3B5C"],
                ],
                text=[[f"${v:.2f}" for v in row] for row in heat_pivot.values],
                texttemplate="%{text}",
                textfont={"size": 10, "family": "JetBrains Mono, monospace"},
                colorbar={"title": "Spread $"},
            )
        )
        heat_fig.update_layout(
            template="plotly_dark",
            paper_bgcolor=CARD_BG,
            plot_bgcolor=BG_DARK,
            height=340,
            margin={"l": 12, "r": 12, "t": 24, "b": 12},
            xaxis={"title": "Hour (UTC)"},
            font={"family": "JetBrains Mono, monospace", "color": TEXT_PRIMARY},
        )
        st.plotly_chart(heat_fig, use_container_width=True)

    # 6. Order-Tape & MA Crossover Scanner Table
    st.markdown("<div class='section-label'>6 // Live Market Scanner & MA Crossover Tape</div>", unsafe_allow_html=True)
    scanner = latest_per_symbol.copy()
    scanner["signal"] = scanner.apply(
        lambda r: "BULL (ABOVE 1H MA)" if r["close"] > r["moving_avg_1hour"] else "BEAR (BELOW 1H MA)",
        axis=1,
    )
    table_cols = [
        "symbol",
        "signal",
        "close",
        "previous_close",
        "price_change",
        "price_change_pct",
        "moving_avg_5min",
        "moving_avg_1hour",
        "volatility",
        "is_spike",
        "volume",
        "timestamp",
    ]
    display_df = scanner[table_cols].sort_values("price_change_pct", ascending=False)

    def _color_delta(val: float) -> str:
        color = BULL_GREEN if val >= 0 else BEAR_RED
        return f"color: {color}; font-weight: 700;"

    def _color_signal(val: str) -> str:
        color = BULL_GREEN if val.startswith("BULL") else BEAR_RED
        return f"color: {color}; font-weight: 700;"

    styled = (
        display_df.style.map(_color_delta, subset=["price_change", "price_change_pct"])
        .map(_color_signal, subset=["signal"])
        .format(
            {
                "close": "${:,.2f}",
                "previous_close": "${:,.2f}",
                "price_change": "{:+.2f}",
                "price_change_pct": "{:+.2f}%",
                "moving_avg_5min": "${:,.2f}",
                "moving_avg_1hour": "${:,.2f}",
                "volatility": "${:,.2f}",
                "volume": "{:,}",
            }
        )
    )
    st.dataframe(styled, use_container_width=True, hide_index=True)


def render_dashboard() -> None:
    """Render the trading terminal dashboard with sidebar controls and 30s live refresh."""
    st.set_page_config(
        page_title="Stock Market Live Trading Terminal",
        page_icon="📈",
        layout="wide",
    )
    _inject_terminal_styles()

    has_cloud_creds = bool(
        _get_setting("S3_PROCESSED_BUCKET")
        and _get_setting("AWS_ACCESS_KEY_ID")
        and _get_setting("S3_PROCESSED_BUCKET") != "stock-market-pipeline-processed-dev"
    )
    source_options = [
        "Live Yahoo Finance (yfinance)",
        "Cloud S3 / R2 Parquet",
        "Local Processed Parquet",
    ]
    default_source_idx = 1 if has_cloud_creds else 0

    with st.sidebar:
        st.markdown("### TERMINAL CONTROLS")
        source_mode = st.radio("Market Feed Source", options=source_options, index=default_source_idx)
        auto_refresh = st.toggle("Auto-Refresh Every 30s", value=True)
        candle_timeframe = st.radio("Candlestick Interval", options=["1m", "5m"], horizontal=True, index=0)
        show_ma5 = st.checkbox("Overlay 5-Min MA", value=True)
        show_ma1h = st.checkbox("Overlay 1-Hour MA", value=True)

        local_dir = _get_setting("LOCAL_PROCESSED_DIR", "data/processed")
        s3_bucket = _get_setting("S3_PROCESSED_BUCKET", "stock-market-pipeline-processed-dev")

        if source_mode == "Local Processed Parquet":
            local_dir = st.text_input("Local Parquet Directory", value=local_dir)
        elif source_mode == "Cloud S3 / R2 Parquet":
            s3_bucket = st.text_input("S3 / R2 Processed Bucket", value=s3_bucket)

        if st.button("Force Refresh Tick", use_container_width=True):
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

        selected_symbols = st.multiselect("Watchlist Symbols", options=avail_symbols, default=avail_symbols)
        selected_dates = st.multiselect("Session Date (UTC)", options=avail_dates, default=[avail_dates[0]])
        hour_range = st.slider("Session Hours (UTC)", min_value=0, max_value=23, value=(0, 23))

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
                candle_timeframe=candle_timeframe,
                show_ma5=show_ma5,
                show_ma1h=show_ma1h,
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
            candle_timeframe=candle_timeframe,
            show_ma5=show_ma5,
            show_ma1h=show_ma1h,
        )


if __name__ == "__main__":
    render_dashboard()
