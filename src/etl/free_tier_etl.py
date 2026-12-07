"""Lightweight Pandas/PyArrow ETL worker for $0/mo free-tier VMs (1 GB RAM).

Mirrors src/glue/transform_stocks.py without requiring a JVM or AWS Glue:
- Incrementally reads raw NDJSON objects from S3 or Cloudflare R2
- Enforces the >5% bad-row data quality gate
- Deduplicates by (symbol, timestamp) keeping the latest record
- Computes moving_avg_5min, moving_avg_1hour, volatility, and is_spike
- Writes Snappy Parquet partitioned by symbol=<SYM>/date=<YYYY-MM-DD>/
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import os
import signal
import sys
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
from dotenv import load_dotenv

from src.common.cloud import create_s3_client

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
logger = logging.getLogger("free_tier_etl")


class DataQualityError(RuntimeError):
    """Raised when the bad-row ratio exceeds the configured threshold."""


def transform_pandas_dataframe(
    raw_df: pd.DataFrame,
    max_bad_row_ratio: float = 0.05,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Apply schema casting, DQ gate, deduplication, and rolling metrics."""
    if raw_df.empty:
        return raw_df, {"total_rows": 0, "valid_rows": 0, "rejected_rows": 0, "bad_ratio": 0.0}

    df = raw_df.copy()
    total_rows = len(df)

    df["symbol"] = df.get("symbol", pd.Series(dtype=object)).astype(str).str.strip().str.upper()
    df.loc[df["symbol"].isin(["", "NONE", "NAN", "NULL"]), "symbol"] = None
    df["timestamp"] = pd.to_datetime(df.get("timestamp"), utc=True, errors="coerce")

    for col in ("open", "high", "low", "close", "previous_close", "price_change", "price_change_pct"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        else:
            df[col] = float("nan")

    df["volume"] = pd.to_numeric(df.get("volume"), errors="coerce")

    valid_mask = (
        df["symbol"].notna()
        & df["timestamp"].notna()
        & df["close"].notna()
        & (df["close"] > 0.0)
        & df["volume"].notna()
        & (df["volume"] >= 0)
    )

    rejected_rows = int((~valid_mask).sum())
    valid_rows = total_rows - rejected_rows
    bad_ratio = rejected_rows / total_rows

    if rejected_rows > 0:
        logger.warning(
            "DQ rejected %d/%d rows (%.2f%%)",
            rejected_rows,
            total_rows,
            bad_ratio * 100.0,
        )
    if bad_ratio > max_bad_row_ratio:
        raise DataQualityError(
            f"Data quality failed: {rejected_rows}/{total_rows} bad rows "
            f"({bad_ratio:.2%}) exceeds {max_bad_row_ratio:.2%}"
        )

    clean = df[valid_mask].copy()
    clean["volume"] = clean["volume"].astype("int64")

    # Fill derived deltas when missing
    missing_delta = clean["price_change"].isna() & clean["previous_close"].notna()
    clean.loc[missing_delta, "price_change"] = (
        clean.loc[missing_delta, "close"] - clean.loc[missing_delta, "previous_close"]
    ).round(4)

    missing_pct = (
        clean["price_change_pct"].isna()
        & clean["previous_close"].notna()
        & (clean["previous_close"] > 0)
    )
    clean.loc[missing_pct, "price_change_pct"] = (
        ((clean.loc[missing_pct, "close"] - clean.loc[missing_pct, "previous_close"]) / clean.loc[missing_pct, "previous_close"])
        * 100.0
    ).round(4)
    clean["price_change_pct"] = clean["price_change_pct"].fillna(0.0)

    # Deduplicate by (symbol, timestamp), keeping latest occurrence
    clean = clean.drop_duplicates(subset=["symbol", "timestamp"], keep="last")

    # Compute rolling 5m and 1h averages per symbol
    enriched_parts: list[pd.DataFrame] = []
    for _sym, group in clean.groupby("symbol", sort=False):
        g = group.sort_values("timestamp").set_index("timestamp")
        g["moving_avg_5min"] = g["close"].rolling("5min", min_periods=1).mean().round(4)
        g["moving_avg_1hour"] = g["close"].rolling("60min", min_periods=1).mean().round(4)
        enriched_parts.append(g.reset_index())

    enriched = pd.concat(enriched_parts, ignore_index=True)
    enriched["volatility"] = (enriched["high"] - enriched["low"]).round(4)
    enriched["is_spike"] = enriched["price_change_pct"].abs() > 2.0
    enriched["date"] = enriched["timestamp"].dt.strftime("%Y-%m-%d")

    output_cols = [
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
        "moving_avg_5min",
        "moving_avg_1hour",
        "volatility",
        "is_spike",
        "date",
    ]
    metrics = {
        "total_rows": total_rows,
        "valid_rows": valid_rows,
        "rejected_rows": rejected_rows,
        "bad_ratio": bad_ratio,
        "output_rows": len(enriched),
    }
    return enriched[output_cols], metrics


def _load_manifest(manifest_path: str) -> set[str]:
    path = Path(manifest_path)
    if not path.exists():
        return set()
    return set(json.loads(path.read_text(encoding="utf-8")).get("processed_keys", []))


def _save_manifest(manifest_path: str, keys: set[str]) -> None:
    path = Path(manifest_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"processed_keys": sorted(keys)}), encoding="utf-8")
    os.replace(tmp, path)


def run_incremental_etl(
    s3_client: Any,
    raw_bucket: str,
    processed_bucket: str,
    manifest_path: str = ".checkpoints/etl_processed_keys.json",
    max_bad_row_ratio: float = 0.05,
) -> dict[str, Any]:
    """Process any newly landed raw JSON objects and upload partitioned Parquet."""
    processed_keys = _load_manifest(manifest_path)
    paginator = s3_client.get_paginator("list_objects_v2")

    new_keys: list[str] = []
    for page in paginator.paginate(Bucket=raw_bucket, Prefix="raw/"):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".json") and key not in processed_keys:
                new_keys.append(key)

    if not new_keys:
        logger.info("No new raw JSON objects in s3://%s/raw/", raw_bucket)
        return {"files_processed": 0, "output_rows": 0}

    records: list[dict[str, Any]] = []
    for key in new_keys:
        resp = s3_client.get_object(Bucket=raw_bucket, Key=key)
        with resp["Body"] as body:
            text = body.read().decode("utf-8")
        for line in text.splitlines():
            line = line.strip()
            if line:
                records.append(json.loads(line))

    if not records:
        processed_keys.update(new_keys)
        _save_manifest(manifest_path, processed_keys)
        return {"files_processed": len(new_keys), "output_rows": 0}

    transformed, metrics = transform_pandas_dataframe(
        pd.DataFrame(records),
        max_bad_row_ratio=max_bad_row_ratio,
    )

    batch_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:6]
    uploaded = 0
    for (symbol, date_val), part_df in transformed.groupby(["symbol", "date"]):
        buf = io.BytesIO()
        part_df.drop(columns=["symbol", "date"]).to_parquet(
            buf,
            engine="pyarrow",
            compression="snappy",
            index=False,
        )
        out_key = f"processed/symbol={symbol}/date={date_val}/part_{batch_id}.parquet"
        s3_client.put_object(
            Bucket=processed_bucket,
            Key=out_key,
            Body=buf.getvalue(),
            ContentType="application/octet-stream",
        )
        uploaded += 1

    processed_keys.update(new_keys)
    _save_manifest(manifest_path, processed_keys)
    logger.info(
        "Incremental ETL complete: %d raw file(s) -> %d Parquet partition(s) (%d rows)",
        len(new_keys),
        uploaded,
        metrics["output_rows"],
    )
    return {"files_processed": len(new_keys), "partitions_written": uploaded, **metrics}


def main(argv: list[str] | None = None) -> int:
    """CLI entry point supporting --once or continuous loop mode."""
    load_dotenv()
    parser = argparse.ArgumentParser(description="Free-tier lightweight stock ETL worker")
    parser.add_argument("--once", action="store_true", help="Run a single ETL pass and exit")
    parser.add_argument(
        "--interval",
        type=int,
        default=int(os.getenv("ETL_INTERVAL_SECONDS", "120")),
        help="Polling interval in seconds when running continuously",
    )
    args = parser.parse_args(argv)

    raw_bucket = os.getenv("S3_RAW_BUCKET", "stock-market-pipeline-raw-dev")
    processed_bucket = os.getenv("S3_PROCESSED_BUCKET", "stock-market-pipeline-processed-dev")
    manifest_path = os.getenv("ETL_MANIFEST_FILE", ".checkpoints/etl_processed_keys.json")
    s3_client = create_s3_client()

    if args.once:
        run_incremental_etl(s3_client, raw_bucket, processed_bucket, manifest_path)
        return 0

    stop_event = threading.Event()

    def _stop(signum: int, _frame: Any) -> None:
        logger.info("Received signal %d, stopping free-tier ETL...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    logger.info("Starting continuous free-tier ETL every %ds", args.interval)
    while not stop_event.is_set():
        try:
            run_incremental_etl(s3_client, raw_bucket, processed_bucket, manifest_path)
        except Exception as exc:  # noqa: BLE001
            logger.error("ETL pass failed: %s", exc)
        stop_event.wait(timeout=max(10, args.interval))
    return 0


if __name__ == "__main__":
    sys.exit(main())
