"""AWS Glue PySpark ETL job for transforming raw stock market JSON into Parquet.

Reads raw newline-delimited JSON from S3, normalizes and casts schema types,
enforces data quality thresholds (fails if >5% bad rows), deduplicates by
(symbol, timestamp), computes rolling 5-minute and 1-hour moving averages,
volatility, and spike flags, and writes Parquet partitioned by (symbol, date).

Supports execution both inside AWS Glue (via awsglue) and locally with PySpark.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
logger = logging.getLogger("transform_stocks")


class DataQualityError(RuntimeError):
    """Raised when the bad-row ratio exceeds the configured threshold."""


RAW_STOCK_SCHEMA = StructType(
    [
        StructField("symbol", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("open", DoubleType(), True),
        StructField("high", DoubleType(), True),
        StructField("low", DoubleType(), True),
        StructField("close", DoubleType(), True),
        StructField("volume", LongType(), True),
        StructField("previous_close", DoubleType(), True),
        StructField("price_change", DoubleType(), True),
        StructField("price_change_pct", DoubleType(), True),
        StructField("ingested_at", StringType(), True),
    ]
)


def flatten_and_cast(df: DataFrame) -> DataFrame:
    """Flatten nested JSON fields if present and cast columns to canonical types."""
    # Support either top-level JSON fields or nested `record` payloads
    if "record" in df.columns and "symbol" not in df.columns:
        df = df.select("record.*")

    def _col_or_null(name: str, data_type: Any) -> Any:
        if name in df.columns:
            return F.col(name).cast(data_type)
        return F.lit(None).cast(data_type)

    casted = df.select(
        F.upper(F.trim(_col_or_null("symbol", StringType()))).alias("symbol"),
        F.to_timestamp(_col_or_null("timestamp", StringType())).alias("timestamp"),
        _col_or_null("open", DoubleType()).alias("open"),
        _col_or_null("high", DoubleType()).alias("high"),
        _col_or_null("low", DoubleType()).alias("low"),
        _col_or_null("close", DoubleType()).alias("close"),
        _col_or_null("volume", LongType()).alias("volume"),
        _col_or_null("previous_close", DoubleType()).alias("previous_close"),
        _col_or_null("price_change", DoubleType()).alias("price_change"),
        _col_or_null("price_change_pct", DoubleType()).alias("price_change_pct"),
        _col_or_null("ingested_at", StringType()).alias("ingested_at"),
    )

    # Recompute derived price deltas when absent in raw payload
    casted = casted.withColumn(
        "price_change",
        F.when(
            F.col("price_change").isNotNull(),
            F.col("price_change"),
        )
        .when(
            F.col("close").isNotNull() & F.col("previous_close").isNotNull(),
            F.round(F.col("close") - F.col("previous_close"), 4),
        )
        .otherwise(F.lit(None).cast(DoubleType())),
    ).withColumn(
        "price_change_pct",
        F.when(
            F.col("price_change_pct").isNotNull(),
            F.col("price_change_pct"),
        )
        .when(
            F.col("close").isNotNull()
            & F.col("previous_close").isNotNull()
            & (F.col("previous_close") > 0),
            F.round(
                ((F.col("close") - F.col("previous_close")) / F.col("previous_close"))
                * 100.0,
                4,
            ),
        )
        .otherwise(F.lit(0.0)),
    )
    return casted


def validate_data_quality(
    df: DataFrame,
    max_bad_row_ratio: float = 0.05,
) -> tuple[DataFrame, dict[str, Any]]:
    """Filter invalid rows, log rejections, and fail if bad rows exceed threshold.

    Valid row rules:
    - symbol is not null and not empty
    - timestamp is not null
    - close is not null and close > 0
    - volume is not null and volume >= 0
    """
    valid_condition = (
        F.col("symbol").isNotNull()
        & (F.length(F.col("symbol")) > 0)
        & F.col("timestamp").isNotNull()
        & F.col("close").isNotNull()
        & (F.col("close") > 0.0)
        & F.col("volume").isNotNull()
        & (F.col("volume") >= 0)
    )

    flagged = df.withColumn("_is_valid", valid_condition).cache()
    total_rows = flagged.count()
    if total_rows == 0:
        flagged.unpersist()
        return df.limit(0), {"total_rows": 0, "valid_rows": 0, "rejected_rows": 0, "bad_ratio": 0.0}

    bad_df = flagged.filter(~F.col("_is_valid")).drop("_is_valid")
    good_df = flagged.filter(F.col("_is_valid")).drop("_is_valid")

    rejected_rows = bad_df.count()
    valid_rows = total_rows - rejected_rows
    bad_ratio = rejected_rows / total_rows

    if rejected_rows > 0:
        sample_bad = [row.asDict(recursive=True) for row in bad_df.limit(10).collect()]
        logger.warning(
            "Data quality check rejected %d/%d rows (%.2f%%). Sample rejected rows: %s",
            rejected_rows,
            total_rows,
            bad_ratio * 100.0,
            sample_bad,
        )
    else:
        logger.info("Data quality check passed: %d/%d rows valid (0 rejected).", valid_rows, total_rows)

    flagged.unpersist()

    if bad_ratio > max_bad_row_ratio:
        raise DataQualityError(
            f"Data quality check failed: {rejected_rows}/{total_rows} bad rows "
            f"({bad_ratio:.2%}) exceeds threshold {max_bad_row_ratio:.2%}"
        )

    metrics = {
        "total_rows": total_rows,
        "valid_rows": valid_rows,
        "rejected_rows": rejected_rows,
        "bad_ratio": bad_ratio,
    }
    return good_df, metrics


def deduplicate_stocks(df: DataFrame) -> DataFrame:
    """Deduplicate records by (symbol, timestamp), keeping the latest record."""
    with_seq = df.withColumn("_ingest_seq", F.monotonically_increasing_id()).withColumn(
        "_ingest_ts",
        F.coalesce(
            F.to_timestamp(F.col("ingested_at")),
            F.lit("1970-01-01T00:00:00Z").cast(TimestampType()),
        ),
    )

    dedup_window = Window.partitionBy("symbol", "timestamp").orderBy(
        F.col("_ingest_ts").desc(),
        F.col("_ingest_seq").desc(),
    )

    return (
        with_seq.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_ingest_seq", "_ingest_ts", "ingested_at")
    )


def add_derived_columns(df: DataFrame) -> DataFrame:
    """Add moving averages (5min, 1hour), volatility, spike flag, and date partition."""
    with_epoch = df.withColumn("_ts_epoch", F.col("timestamp").cast("long"))

    window_5min = (
        Window.partitionBy("symbol")
        .orderBy("_ts_epoch")
        .rangeBetween(-300, 0)
    )
    window_1hour = (
        Window.partitionBy("symbol")
        .orderBy("_ts_epoch")
        .rangeBetween(-3600, 0)
    )

    return (
        with_epoch.withColumn(
            "moving_avg_5min",
            F.round(F.avg("close").over(window_5min), 4),
        )
        .withColumn(
            "moving_avg_1hour",
            F.round(F.avg("close").over(window_1hour), 4),
        )
        .withColumn(
            "volatility",
            F.round(F.col("high") - F.col("low"), 4),
        )
        .withColumn(
            "is_spike",
            (F.col("price_change_pct") > 2.0) | (F.col("price_change_pct") < -2.0),
        )
        .withColumn(
            "date",
            F.date_format(F.to_date(F.col("timestamp")), "yyyy-MM-dd"),
        )
        .drop("_ts_epoch")
    )


def transform_dataframe(
    df: DataFrame,
    max_bad_row_ratio: float = 0.05,
) -> tuple[DataFrame, dict[str, Any]]:
    """Run the full PySpark transformation pipeline on a raw DataFrame."""
    casted = flatten_and_cast(df)
    clean_df, metrics = validate_data_quality(casted, max_bad_row_ratio=max_bad_row_ratio)
    deduped_df = deduplicate_stocks(clean_df)
    enriched_df = add_derived_columns(deduped_df)

    final_df = enriched_df.select(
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
    )
    return final_df, metrics


def run_etl(
    spark: SparkSession,
    raw_input_path: str,
    processed_output_path: str,
    max_bad_row_ratio: float = 0.05,
) -> dict[str, Any]:
    """Read raw JSON, apply transformations, and write partitioned Parquet."""
    logger.info("Reading raw JSON stock data from %s", raw_input_path)
    raw_df = (
        spark.read.schema(RAW_STOCK_SCHEMA)
        .option("recursiveFileLookup", "true")
        .json(raw_input_path)
    )

    transformed_df, metrics = transform_dataframe(
        raw_df,
        max_bad_row_ratio=max_bad_row_ratio,
    )

    output_count = transformed_df.count()
    metrics["output_rows"] = output_count
    logger.info(
        "Writing %d transformed records as Parquet to %s partitioned by (symbol, date)",
        output_count,
        processed_output_path,
    )

    if output_count > 0:
        (
            transformed_df.write.mode("append")
            .partitionBy("symbol", "date")
            .parquet(processed_output_path)
        )
    else:
        logger.warning("No valid records to write to %s", processed_output_path)

    return metrics


def trigger_glue_crawler(crawler_name: str, region_name: str = "us-east-1") -> None:
    """Start an AWS Glue Crawler if it is not already running."""
    import boto3
    from botocore.exceptions import ClientError

    glue_client = boto3.client("glue", region_name=region_name)
    try:
        glue_client.start_crawler(Name=crawler_name)
        logger.info("Started AWS Glue Crawler '%s'", crawler_name)
    except glue_client.exceptions.CrawlerRunningException:
        logger.info("AWS Glue Crawler '%s' is already running", crawler_name)
    except ClientError as exc:
        logger.error("Failed to start Glue Crawler '%s': %s", crawler_name, exc)
        raise


def _parse_args(argv: list[str]) -> argparse.Namespace:
    """Parse CLI / Glue job arguments."""
    parser = argparse.ArgumentParser(description="Transform raw stock JSON to Parquet")
    parser.add_argument("--RAW_S3_PATH", required=False, default=os.getenv("RAW_S3_PATH", ""))
    parser.add_argument("--PROCESSED_S3_PATH", required=False, default=os.getenv("PROCESSED_S3_PATH", ""))
    parser.add_argument("--GLUE_CRAWLER_NAME", required=False, default=os.getenv("GLUE_CRAWLER_NAME", ""))
    parser.add_argument("--AWS_REGION", required=False, default=os.getenv("AWS_REGION", "us-east-1"))
    parser.add_argument("--JOB_NAME", required=False, default="stock-market-transform")
    parser.add_argument("--MAX_BAD_ROW_RATIO", type=float, default=0.05)
    args, _unknown = parser.parse_known_args(argv)
    return args


def main(argv: list[str] | None = None) -> int:
    """Entry point supporting both AWS Glue runtime and local Spark execution."""
    args = _parse_args(argv or sys.argv[1:])

    if not args.RAW_S3_PATH or not args.PROCESSED_S3_PATH:
        raw_bucket = os.getenv("S3_RAW_BUCKET", "stock-market-pipeline-raw-dev")
        proc_bucket = os.getenv("S3_PROCESSED_BUCKET", "stock-market-pipeline-processed-dev")
        args.RAW_S3_PATH = args.RAW_S3_PATH or f"s3://{raw_bucket}/raw/"
        args.PROCESSED_S3_PATH = args.PROCESSED_S3_PATH or f"s3://{proc_bucket}/processed/"

    glue_job = None
    try:
        from awsglue.context import GlueContext
        from awsglue.job import Job
        from awsglue.utils import getResolvedOptions

        glue_args = getResolvedOptions(sys.argv, ["JOB_NAME"])
        spark = SparkSession.builder.appName(glue_args["JOB_NAME"]).getOrCreate()
        glue_context = GlueContext(spark.sparkContext)
        glue_job = Job(glue_context)
        glue_job.init(glue_args["JOB_NAME"], glue_args)
        logger.info("Initialized AWS Glue job '%s'", glue_args["JOB_NAME"])
    except ImportError:
        spark = (
            SparkSession.builder.appName(args.JOB_NAME)
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )
        logger.info("Running in local PySpark mode (awsglue not installed)")

    try:
        metrics = run_etl(
            spark=spark,
            raw_input_path=args.RAW_S3_PATH,
            processed_output_path=args.PROCESSED_S3_PATH,
            max_bad_row_ratio=args.MAX_BAD_ROW_RATIO,
        )
        logger.info("ETL completed successfully: %s", metrics)

        if args.GLUE_CRAWLER_NAME:
            trigger_glue_crawler(args.GLUE_CRAWLER_NAME, region_name=args.AWS_REGION)

        if glue_job is not None:
            glue_job.commit()
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
