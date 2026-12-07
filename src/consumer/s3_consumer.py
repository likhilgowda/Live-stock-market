"""Kafka consumer that batches stock market JSON events and writes them to AWS S3.

Implements:
- Batching by record count (500) or time window (60s)
- Date/hour Hive-style S3 partitioning:
  s3://<bucket>/raw/year=YYYY/month=MM/day=DD/hour=HH/stock_data_YYYY-MM-DD-HH-MM.json
- Manual Kafka offset commit only after S3 upload succeeds
- Dead-letter queue (s3://<bucket>/dlq/...) for failed records/batches
- Local checkpointing and backpressure pause/resume handling
- Graceful shutdown on SIGINT/SIGTERM
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import threading
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol

from botocore.exceptions import ClientError
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from dotenv import load_dotenv

from src.common.cloud import build_kafka_security_config, create_s3_client as _shared_create_s3_client


def configure_logging(level: str | None = None) -> logging.Logger:
    """Configure console logging for the S3 consumer."""
    resolved_level = (level or os.getenv("LOG_LEVEL", "INFO")).upper()
    logging.basicConfig(
        level=getattr(logging, resolved_level, logging.INFO),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )
    return logging.getLogger("s3_consumer")


logger = configure_logging()


class S3ClientLike(Protocol):
    """Subset of boto3 S3 client used by this consumer."""

    def put_object(self, **kwargs: Any) -> dict[str, Any]: ...

    def head_object(self, **kwargs: Any) -> dict[str, Any]: ...


@dataclass(frozen=True, slots=True)
class ConsumerConfig:
    """Runtime settings for the Kafka-to-S3 consumer."""

    bootstrap_servers: str
    topic: str
    group_id: str
    aws_region: str
    s3_raw_bucket: str
    batch_size: int = 500
    batch_timeout_seconds: int = 60
    checkpoint_file: str = ".checkpoints/s3_consumer_checkpoint.json"
    max_s3_retries: int = 3
    retry_base_delay_seconds: float = 2.0

    @classmethod
    def from_env(cls) -> ConsumerConfig:
        """Load consumer settings from environment variables."""
        load_dotenv()
        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            topic=os.getenv("KAFKA_TOPIC", "stock-market-data"),
            group_id=os.getenv("KAFKA_CONSUMER_GROUP", "stock-s3-consumer"),
            aws_region=os.getenv("AWS_REGION", "us-east-1"),
            s3_raw_bucket=os.getenv("S3_RAW_BUCKET", "stock-market-pipeline-raw-dev"),
            batch_size=max(1, int(os.getenv("CONSUMER_BATCH_SIZE", "500"))),
            batch_timeout_seconds=max(
                1, int(os.getenv("CONSUMER_BATCH_TIMEOUT_SECONDS", "60"))
            ),
            checkpoint_file=os.getenv(
                "CONSUMER_CHECKPOINT_FILE", ".checkpoints/s3_consumer_checkpoint.json"
            ),
            max_s3_retries=max(1, int(os.getenv("MAX_RETRIES", "3"))),
            retry_base_delay_seconds=max(
                0.1, float(os.getenv("RETRY_BASE_DELAY_SECONDS", "2.0"))
            ),
        )


def create_kafka_consumer(config: ConsumerConfig) -> Consumer:
    """Create a confluent_kafka Consumer with manual commit semantics."""
    conf: dict[str, Any] = {
        "bootstrap.servers": config.bootstrap_servers,
        "group.id": config.group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "max.poll.interval.ms": 300000,
        "session.timeout.ms": 45000,
        "fetch.max.bytes": 52428800,
    }
    conf.update(build_kafka_security_config())
    return Consumer(conf)


def create_s3_client(region_name: str) -> Any:
    """Create a reusable boto3 S3 client supporting AWS S3 and Cloudflare R2."""
    return _shared_create_s3_client(region_name=region_name)


def parse_event_datetime(timestamp_str: str | None) -> datetime:
    """Parse an ISO-8601 timestamp string into a UTC datetime."""
    if not timestamp_str:
        return datetime.now(timezone.utc)
    normalized = timestamp_str.replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return datetime.now(timezone.utc)


def build_raw_s3_key(dt: datetime, suffix: str = "") -> str:
    """Build partitioned S3 object key matching Athena partition layout.

    Format:
      raw/year=YYYY/month=MM/day=DD/hour=HH/stock_data_YYYY-MM-DD-HH-MM[suffix].json
    """
    utc_dt = dt.astimezone(timezone.utc)
    date_prefix = (
        f"raw/year={utc_dt:%Y}/month={utc_dt:%m}/day={utc_dt:%d}/hour={utc_dt:%H}"
    )
    filename = f"stock_data_{utc_dt:%Y-%m-%d-%H-%M}{suffix}.json"
    return f"{date_prefix}/{filename}"


def build_dlq_s3_key(dt: datetime) -> str:
    """Build dead-letter S3 object key for failed records or batches."""
    utc_dt = dt.astimezone(timezone.utc)
    unique_id = uuid.uuid4().hex[:8]
    return (
        f"dlq/year={utc_dt:%Y}/month={utc_dt:%m}/day={utc_dt:%d}/hour={utc_dt:%H}/"
        f"dlq_{utc_dt:%Y-%m-%d-%H-%M}_{unique_id}.json"
    )


def _object_exists(s3_client: S3ClientLike, bucket: str, key: str) -> bool:
    """Check whether an S3 key already exists without downloading its body."""
    try:
        s3_client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code in ("404", "NoSuchKey", "NotFound") or status == 404:
            return False
        raise


def _resolve_unique_raw_key(
    s3_client: S3ClientLike, bucket: str, dt: datetime
) -> str:
    """Return the canonical minute key if unused, else add a unique suffix."""
    base_key = build_raw_s3_key(dt)
    if not _object_exists(s3_client, bucket, base_key):
        return base_key
    return build_raw_s3_key(dt, suffix=f"_{uuid.uuid4().hex[:6]}")


def write_checkpoint(
    checkpoint_path: str,
    offsets: dict[tuple[str, int], int],
    total_records: int,
) -> None:
    """Atomically write committed partition offsets and counters to disk."""
    path = Path(checkpoint_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "total_records_written": total_records,
        "offsets": {f"{topic}:{part}": offset for (topic, part), offset in offsets.items()},
    }
    tmp_path = path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    os.replace(tmp_path, path)


def load_checkpoint(checkpoint_path: str) -> dict[str, Any]:
    """Load existing checkpoint metadata if present."""
    path = Path(checkpoint_path)
    if not path.exists():
        return {"total_records_written": 0, "offsets": {}}
    return json.loads(path.read_text(encoding="utf-8"))


def upload_bytes_with_retry(
    s3_client: S3ClientLike,
    bucket: str,
    key: str,
    body: bytes,
    max_retries: int = 3,
    base_delay_seconds: float = 2.0,
) -> None:
    """Upload bytes to S3 with exponential backoff on ClientError."""
    for attempt in range(1, max_retries + 1):
        try:
            s3_client.put_object(
                Bucket=bucket,
                Key=key,
                Body=body,
                ContentType="application/x-ndjson",
            )
            return
        except ClientError as exc:
            if attempt >= max_retries:
                raise
            delay = base_delay_seconds * (2 ** (attempt - 1))
            logger.warning(
                "S3 upload failed for s3://%s/%s (attempt %d/%d): %s; retrying in %.1fs",
                bucket,
                key,
                attempt,
                max_retries,
                exc,
                delay,
            )
            time.sleep(delay)


def write_dlq_records(
    s3_client: S3ClientLike,
    bucket: str,
    records: list[dict[str, Any]],
    error_reason: str,
) -> str:
    """Write failed payloads and error metadata to the S3 dead-letter folder."""
    now = datetime.now(timezone.utc)
    dlq_key = build_dlq_s3_key(now)
    dlq_lines = [
        json.dumps(
            {
                "dlq_timestamp": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "error_reason": error_reason,
                "record": rec,
            },
            separators=(",", ":"),
        )
        for rec in records
    ]
    payload = ("\n".join(dlq_lines) + "\n").encode("utf-8")
    upload_bytes_with_retry(
        s3_client=s3_client,
        bucket=bucket,
        key=dlq_key,
        body=payload,
        max_retries=2,
        base_delay_seconds=1.0,
    )
    logger.warning("Routed %d failed record(s) to DLQ s3://%s/%s", len(records), bucket, dlq_key)
    return dlq_key


def group_records_by_hour(
    records: list[dict[str, Any]],
) -> dict[tuple[int, int, int, int], tuple[datetime, list[dict[str, Any]]]]:
    """Group JSON records into (year, month, day, hour) buckets for Athena partitions."""
    grouped: dict[tuple[int, int, int, int], list[dict[str, Any]]] = defaultdict(list)
    rep_dt: dict[tuple[int, int, int, int], datetime] = {}

    for rec in records:
        dt = parse_event_datetime(rec.get("timestamp"))
        bucket_key = (dt.year, dt.month, dt.day, dt.hour)
        grouped[bucket_key].append(rec)
        if bucket_key not in rep_dt or dt > rep_dt[bucket_key]:
            rep_dt[bucket_key] = dt

    return {k: (rep_dt[k], v) for k, v in grouped.items()}


def flush_batch_to_s3(
    s3_client: S3ClientLike,
    config: ConsumerConfig,
    records: list[dict[str, Any]],
) -> list[str]:
    """Flush a batch of records partitioned by event date/hour to S3.

    Returns the list of S3 keys written. If a partition upload fails after retries,
    the failing records are routed to the DLQ folder before re-raising if DLQ also fails.
    """
    if not records:
        return []

    written_keys: list[str] = []
    partitioned = group_records_by_hour(records)

    for _part_tuple, (part_dt, part_records) in sorted(partitioned.items()):
        ndjson_body = (
            "\n".join(json.dumps(item, separators=(",", ":")) for item in part_records)
            + "\n"
        ).encode("utf-8")

        try:
            s3_key = _resolve_unique_raw_key(s3_client, config.s3_raw_bucket, part_dt)
            upload_bytes_with_retry(
                s3_client=s3_client,
                bucket=config.s3_raw_bucket,
                key=s3_key,
                body=ndjson_body,
                max_retries=config.max_s3_retries,
                base_delay_seconds=config.retry_base_delay_seconds,
            )
            written_keys.append(s3_key)
            logger.info(
                "Flushed %d record(s) to s3://%s/%s",
                len(part_records),
                config.s3_raw_bucket,
                s3_key,
            )
        except Exception as exc:  # noqa: BLE001 - route failed batch to DLQ
            logger.error("Failed to write raw batch to S3: %s", exc)
            write_dlq_records(
                s3_client=s3_client,
                bucket=config.s3_raw_bucket,
                records=part_records,
                error_reason=str(exc),
            )
    return written_keys


class StockS3Consumer:
    """Stateful Kafka consumer with batch buffering, S3 persistence, and backpressure."""

    def __init__(
        self,
        config: ConsumerConfig,
        kafka_consumer: Any | None = None,
        s3_client: S3ClientLike | None = None,
    ) -> None:
        self.config = config
        self.consumer = kafka_consumer or create_kafka_consumer(config)
        self.s3_client = s3_client or create_s3_client(config.aws_region)
        self._buffer: list[dict[str, Any]] = []
        self._dlq_buffer: list[dict[str, Any]] = []
        self._batch_offsets: dict[tuple[str, int], int] = {}
        self._committed_offsets: dict[tuple[str, int], int] = {}
        self._batch_start = time.monotonic()
        checkpoint = load_checkpoint(config.checkpoint_file)
        self._total_records = int(checkpoint.get("total_records_written", 0))
        self._paused = False

    def _pause_for_backpressure(self) -> None:
        """Pause Kafka partition consumption while downstream S3 recovers."""
        if self._paused:
            return
        assignment = self.consumer.assignment()
        if assignment:
            self.consumer.pause(assignment)
            self._paused = True
            logger.warning("Paused %d Kafka partition(s) due to backpressure", len(assignment))

    def _resume_consumption(self) -> None:
        """Resume Kafka partition consumption after S3 flush succeeds."""
        if not self._paused:
            return
        assignment = self.consumer.assignment()
        if assignment:
            self.consumer.resume(assignment)
        self._paused = False
        logger.info("Resumed Kafka consumption after flush recovery")

    def _commit_batch_offsets(self) -> None:
        """Synchronously commit the highest offset+1 per partition after S3 write."""
        if not self._batch_offsets:
            return
        topic_partitions = [
            TopicPartition(topic, partition, offset + 1)
            for (topic, partition), offset in self._batch_offsets.items()
        ]
        self.consumer.commit(offsets=topic_partitions, asynchronous=False)
        for key, offset in self._batch_offsets.items():
            self._committed_offsets[key] = offset + 1
        write_checkpoint(
            self.config.checkpoint_file,
            self._committed_offsets,
            self._total_records,
        )
        self._batch_offsets.clear()

    def flush(self) -> list[str]:
        """Flush buffered valid and malformed records to S3, then commit offsets."""
        if not self._buffer and not self._dlq_buffer:
            self._batch_start = time.monotonic()
            return []

        written_keys: list[str] = []
        try:
            if self._dlq_buffer:
                dlq_key = write_dlq_records(
                    s3_client=self.s3_client,
                    bucket=self.config.s3_raw_bucket,
                    records=self._dlq_buffer,
                    error_reason="Malformed JSON payload in Kafka message",
                )
                written_keys.append(dlq_key)
                self._dlq_buffer.clear()

            if self._buffer:
                keys = flush_batch_to_s3(
                    s3_client=self.s3_client,
                    config=self.config,
                    records=self._buffer,
                )
                written_keys.extend(keys)
                self._total_records += len(self._buffer)
                self._buffer.clear()

            self._commit_batch_offsets()
            self._resume_consumption()
            self._batch_start = time.monotonic()
            return written_keys
        except Exception as exc:  # noqa: BLE001 - preserve offsets on total S3 outage
            logger.error("Flush aborted; offsets NOT committed: %s", exc)
            self._pause_for_backpressure()
            raise

    def process_message(self, msg: Any) -> None:
        """Decode a single Kafka message and append it to the current batch."""
        raw_value = msg.value()
        tp_key = (msg.topic(), msg.partition())
        self._batch_offsets[tp_key] = msg.offset()

        if raw_value is None:
            self._dlq_buffer.append({"raw_value": None, "offset": msg.offset()})
            return

        try:
            decoded = json.loads(raw_value.decode("utf-8"))
            if not isinstance(decoded, dict) or "symbol" not in decoded:
                raise ValueError("Payload must be a JSON object containing 'symbol'")
            self._buffer.append(decoded)
        except Exception as exc:  # noqa: BLE001 - capture poison pills for DLQ
            logger.warning(
                "Malformed message on %s[%d]@%d routed to DLQ buffer: %s",
                msg.topic(),
                msg.partition(),
                msg.offset(),
                exc,
            )
            self._dlq_buffer.append(
                {
                    "raw_value": raw_value.decode("utf-8", errors="replace"),
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                }
            )

    def should_flush(self) -> bool:
        """Return True when batch count or timeout threshold has been reached."""
        total_buffered = len(self._buffer) + len(self._dlq_buffer)
        if total_buffered == 0:
            return False
        if total_buffered >= self.config.batch_size:
            return True
        return (time.monotonic() - self._batch_start) >= self.config.batch_timeout_seconds

    def run(self, stop_event: threading.Event | None = None) -> None:
        """Run the consume-batch-flush loop until stop_event is set."""
        signal_stop = stop_event or threading.Event()
        self.consumer.subscribe([self.config.topic])
        logger.info(
            "Starting S3 consumer | brokers=%s | topic=%s | group=%s | bucket=s3://%s | batch=%d/%ds",
            self.config.bootstrap_servers,
            self.config.topic,
            self.config.group_id,
            self.config.s3_raw_bucket,
            self.config.batch_size,
            self.config.batch_timeout_seconds,
        )

        try:
            while not signal_stop.is_set():
                if self._paused:
                    signal_stop.wait(timeout=self.config.retry_base_delay_seconds)
                    try:
                        self.flush()
                    except Exception:  # noqa: BLE001 - stay paused until S3 recovers
                        continue

                msg = self.consumer.poll(timeout=1.0)
                if msg is not None:
                    err = msg.error()
                    if err is not None:
                        if err.code() != KafkaError._PARTITION_EOF:
                            logger.error("Kafka consumer error: %s", err)
                    else:
                        self.process_message(msg)

                if self.should_flush():
                    try:
                        self.flush()
                    except Exception:  # noqa: BLE001 - retry on next loop iteration
                        pass
        finally:
            logger.info("Graceful shutdown: flushing remaining buffered messages...")
            try:
                self.flush()
            except Exception as exc:  # noqa: BLE001
                logger.error("Final flush failed during shutdown: %s", exc)
            self.consumer.close()
            logger.info("S3 consumer stopped cleanly.")


def main() -> int:
    """Entry point for the Kafka-to-S3 consumer."""
    config = ConsumerConfig.from_env()
    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame: Any) -> None:
        logger.info("Received signal %d, shutting down S3 consumer...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    try:
        consumer_app = StockS3Consumer(config)
        consumer_app.run(stop_event=stop_event)
        return 0
    except KafkaException as exc:
        logger.exception("Kafka failure in S3 consumer: %s", exc)
        return 1
    except Exception as exc:  # noqa: BLE001
        logger.exception("Fatal S3 consumer error: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
