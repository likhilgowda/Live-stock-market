"""Unit tests for src/etl/free_tier_etl.py using moto S3 mock."""

from __future__ import annotations

import json
from pathlib import Path

import boto3
import pandas as pd
import pytest
from moto import mock_aws

from src.etl.free_tier_etl import (
    DataQualityError,
    run_incremental_etl,
    transform_pandas_dataframe,
)


def test_free_tier_etl_dq_gate_and_metrics() -> None:
    df = pd.DataFrame(
        [
            {"symbol": "AAPL", "timestamp": "2026-12-04T14:00:00Z", "open": 100, "high": 102, "low": 99, "close": 100, "volume": 1000, "previous_close": 100},
            {"symbol": "AAPL", "timestamp": "2026-12-04T14:20:00Z", "open": 109, "high": 111, "low": 108, "close": 110, "volume": 1200, "previous_close": 100},
            {"symbol": "AAPL", "timestamp": "2026-12-04T14:22:00Z", "open": 119, "high": 122, "low": 118, "close": 120, "volume": 1500, "previous_close": 100},
        ]
    )
    out, metrics = transform_pandas_dataframe(df)
    assert metrics["valid_rows"] == 3
    latest = out.sort_values("timestamp").iloc[-1]
    assert latest["moving_avg_5min"] == pytest.approx(115.0)
    assert latest["moving_avg_1hour"] == pytest.approx(110.0)
    assert latest["volatility"] == pytest.approx(4.0)
    assert bool(latest["is_spike"]) is True


def test_free_tier_etl_fails_above_5_percent_bad() -> None:
    rows = [
        {"symbol": "MSFT", "timestamp": f"2026-12-04T15:{i:02d}:00Z", "open": 100, "high": 101, "low": 99, "close": 100, "volume": 10, "previous_close": 100}
        for i in range(18)
    ] + [
        {"symbol": "MSFT", "timestamp": "2026-12-04T15:50:00Z", "open": 100, "high": 101, "low": 99, "close": -1.0, "volume": 10, "previous_close": 100},
        {"symbol": None, "timestamp": "2026-12-04T15:51:00Z", "open": 100, "high": 101, "low": 99, "close": 100, "volume": 10, "previous_close": 100},
    ]
    with pytest.raises(DataQualityError):
        transform_pandas_dataframe(pd.DataFrame(rows))


@mock_aws
def test_run_incremental_etl_writes_partitioned_parquet(tmp_path: Path) -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="raw-bkt")
    s3.create_bucket(Bucket="proc-bkt")

    raw_payload = "\n".join(
        [
            json.dumps({"symbol": "NVDA", "timestamp": "2026-12-04T15:00:00Z", "open": 140, "high": 142, "low": 139, "close": 141, "volume": 5000, "previous_close": 138}),
            json.dumps({"symbol": "TSLA", "timestamp": "2026-12-04T15:00:00Z", "open": 300, "high": 305, "low": 298, "close": 304, "volume": 4000, "previous_close": 300}),
        ]
    )
    s3.put_object(
        Bucket="raw-bkt",
        Key="raw/year=2026/month=12/day=04/hour=15/stock_data_2026-12-04-15-00.json",
        Body=raw_payload.encode("utf-8"),
    )

    manifest = str(tmp_path / "manifest.json")
    result1 = run_incremental_etl(s3, "raw-bkt", "proc-bkt", manifest_path=manifest)
    assert result1["files_processed"] == 1
    assert result1["partitions_written"] == 2

    objs = s3.list_objects_v2(Bucket="proc-bkt", Prefix="processed/").get("Contents", [])
    keys = [o["Key"] for o in objs]
    assert any("symbol=NVDA/date=2026-12-04/" in k for k in keys)
    assert any("symbol=TSLA/date=2026-12-04/" in k for k in keys)

    # Second run is idempotent (manifest skips already-processed raw file)
    result2 = run_incremental_etl(s3, "raw-bkt", "proc-bkt", manifest_path=manifest)
    assert result2["files_processed"] == 0
