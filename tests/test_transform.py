"""Unit tests for src/glue/transform_stocks.py (PySpark ETL logic)."""

from __future__ import annotations

import json
import os
import sys
import uuid
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession

from src.glue.transform_stocks import (
    RAW_STOCK_SCHEMA,
    DataQualityError,
    transform_dataframe,
)

COLUMNS = [
    "symbol",
    "timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "previous_close",
    "price_change",
    "price_change_pct",
    "ingested_at",
]


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    """Create a local SparkSession for unit testing transformations."""
    if not os.environ.get("JAVA_HOME") and os.path.exists(r"C:\jdk\jdk\jdk-17.0.10+7\bin\java.exe"):
        os.environ["JAVA_HOME"] = r"C:\jdk\jdk\jdk-17.0.10+7"
        os.environ["PATH"] = rf"C:\jdk\jdk\jdk-17.0.10+7\bin;{os.environ.get('PATH', '')}"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.master("local[2]")
        .appName("stock-transform-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def _make_raw_df(spark: SparkSession, tmp_path: Path, rows: list[tuple]) -> DataFrame:
    """Write rows as JSON Lines and load via Spark's native JSON reader."""
    json_path = tmp_path / f"raw_{uuid.uuid4().hex[:8]}.json"
    lines = [json.dumps(dict(zip(COLUMNS, row))) for row in rows]
    json_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return spark.read.schema(RAW_STOCK_SCHEMA).json(str(json_path))


def test_price_change_pct_and_spike_flag(spark: SparkSession, tmp_path: Path) -> None:
    rows = [
        # Missing price_change & price_change_pct -> computed: +3.0% -> spike=True
        ("AAPL", "2026-12-04T15:00:00Z", 100.0, 104.0, 99.0, 103.0, 1000, 100.0, None, None, None),
        # Negative spike: -2.5% -> spike=True
        ("TSLA", "2026-12-04T15:00:00Z", 200.0, 201.0, 194.0, 195.0, 2000, 200.0, -5.0, -2.5, None),
        # Boundary exactly +2.0% -> spike=False (strictly > 2 or < -2)
        ("MSFT", "2026-12-04T15:00:00Z", 300.0, 307.0, 299.0, 306.0, 1500, 300.0, 6.0, 2.0, None),
    ]
    df = _make_raw_df(spark, tmp_path, rows)

    result_df, metrics = transform_dataframe(df)
    by_sym = {row["symbol"]: row for row in result_df.collect()}

    assert metrics["valid_rows"] == 3
    assert by_sym["AAPL"]["price_change"] == pytest.approx(3.0)
    assert by_sym["AAPL"]["price_change_pct"] == pytest.approx(3.0)
    assert by_sym["AAPL"]["is_spike"] is True
    assert by_sym["AAPL"]["volatility"] == pytest.approx(5.0)
    assert by_sym["AAPL"]["date"] == "2026-12-04"

    assert by_sym["TSLA"]["is_spike"] is True
    assert by_sym["MSFT"]["is_spike"] is False


def test_moving_averages_5min_and_1hour_by_symbol(spark: SparkSession, tmp_path: Path) -> None:
    rows = [
        # AAPL at t=14:00 -> close 100
        ("AAPL", "2026-12-04T14:00:00Z", 100.0, 101.0, 99.0, 100.0, 500, 100.0, 0.0, 0.0, None),
        # AAPL at t=14:20 -> close 110 (outside 5m of 14:22, inside 1h)
        ("AAPL", "2026-12-04T14:20:00Z", 109.0, 111.0, 108.0, 110.0, 600, 100.0, 10.0, 10.0, None),
        # AAPL at t=14:22 -> close 120 (within 5m of 14:20 -> avg_5m=(110+120)/2=115, avg_1h=(100+110+120)/3=110)
        ("AAPL", "2026-12-04T14:22:00Z", 119.0, 121.0, 118.0, 120.0, 700, 100.0, 20.0, 20.0, None),
        # MSFT at t=14:22 -> close 400 (must remain isolated from AAPL)
        ("MSFT", "2026-12-04T14:22:00Z", 399.0, 401.0, 398.0, 400.0, 800, 400.0, 0.0, 0.0, None),
    ]
    df = _make_raw_df(spark, tmp_path, rows)

    result_df, _ = transform_dataframe(df)
    all_rows = result_df.collect()
    aapl_rows = sorted(
        [r for r in all_rows if r["symbol"] == "AAPL"],
        key=lambda r: r["timestamp"],
    )
    msft_row = [r for r in all_rows if r["symbol"] == "MSFT"][0]

    latest_aapl = aapl_rows[-1]
    assert latest_aapl["moving_avg_5min"] == pytest.approx(115.0)
    assert latest_aapl["moving_avg_1hour"] == pytest.approx(110.0)
    assert msft_row["moving_avg_5min"] == pytest.approx(400.0)
    assert msft_row["moving_avg_1hour"] == pytest.approx(400.0)


def test_deduplication_keeps_latest_by_symbol_and_timestamp(spark: SparkSession, tmp_path: Path) -> None:
    rows = [
        ("NVDA", "2026-12-04T15:10:00Z", 140.0, 141.0, 139.0, 140.5, 1000, 139.0, 1.5, 1.08, "2026-12-04T15:10:05Z"),
        ("NVDA", "2026-12-04T15:10:00Z", 140.0, 142.0, 139.0, 141.8, 1250, 139.0, 2.8, 2.01, "2026-12-04T15:10:35Z"),
    ]
    df = _make_raw_df(spark, tmp_path, rows)

    result_df, _ = transform_dataframe(df)
    collected = result_df.collect()

    assert len(collected) == 1
    assert collected[0]["close"] == pytest.approx(141.8)
    assert collected[0]["volume"] == 1250


def test_data_quality_drops_bad_rows_within_threshold(spark: SparkSession, tmp_path: Path) -> None:
    valid_rows = [
        ("AAPL", f"2026-12-04T15:{i:02d}:00Z", 100.0, 101.0, 99.0, 100.5, 100, 100.0, 0.5, 0.5, None)
        for i in range(24)
    ]
    # 1 bad row out of 25 = 4% <= 5% threshold
    bad_row = [(None, "2026-12-04T15:30:00Z", 100.0, 101.0, 99.0, 100.5, 100, 100.0, 0.5, 0.5, None)]
    df = _make_raw_df(spark, tmp_path, valid_rows + bad_row)

    result_df, metrics = transform_dataframe(df, max_bad_row_ratio=0.05)

    assert metrics["total_rows"] == 25
    assert metrics["rejected_rows"] == 1
    assert metrics["valid_rows"] == 24
    assert result_df.count() == 24


def test_data_quality_fails_when_bad_rows_exceed_5_percent(spark: SparkSession, tmp_path: Path) -> None:
    valid_rows = [
        ("GOOGL", f"2026-12-04T15:{i:02d}:00Z", 180.0, 181.0, 179.0, 180.5, 100, 180.0, 0.5, 0.28, None)
        for i in range(18)
    ]
    # 2 bad rows out of 20 = 10% > 5% threshold
    bad_rows = [
        ("GOOGL", "2026-12-04T15:40:00Z", 180.0, 181.0, 179.0, -5.0, 100, 180.0, 0.0, 0.0, None),
        ("AMZN", "2026-12-04T15:41:00Z", 210.0, 211.0, 209.0, 210.5, -10, 210.0, 0.5, 0.24, None),
    ]
    df = _make_raw_df(spark, tmp_path, valid_rows + bad_rows)

    with pytest.raises(DataQualityError, match="exceeds threshold"):
        transform_dataframe(df, max_bad_row_ratio=0.05)
