"""Unit tests for src/consumer/s3_consumer.py using moto S3 mock."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

from src.consumer.s3_consumer import (
    ConsumerConfig,
    StockS3Consumer,
    build_raw_s3_key,
    load_checkpoint,
)


class FakeKafkaMessage:
    """Minimal confluent_kafka Message stand-in."""

    def __init__(self, value: bytes | None, topic: str = "stock-market-data", partition: int = 0, offset: int = 0) -> None:
        self._value = value
        self._topic = topic
        self._partition = partition
        self._offset = offset

    def value(self) -> bytes | None:
        return self._value

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def error(self):
        return None


class FakeKafkaConsumer:
    """In-memory Kafka consumer mock tracking commits and pause/resume."""

    def __init__(self) -> None:
        self.committed: list[list] = []
        self.paused = False

    def subscribe(self, _topics: list[str]) -> None:
        pass

    def assignment(self) -> list[str]:
        return ["stock-market-data-0"]

    def pause(self, _partitions) -> None:
        self.paused = True

    def resume(self, _partitions) -> None:
        self.paused = False

    def commit(self, offsets=None, asynchronous: bool = False) -> None:
        assert asynchronous is False
        self.committed.append(offsets)

    def close(self) -> None:
        pass


def test_build_raw_s3_key_format() -> None:
    dt = datetime(2026, 12, 4, 15, 32, 45, tzinfo=timezone.utc)
    key = build_raw_s3_key(dt)
    assert key == "raw/year=2026/month=12/day=04/hour=15/stock_data_2026-12-04-15-32.json"


@mock_aws
def test_consumer_flushes_to_s3_and_commits_offsets(tmp_path: Path) -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    bucket = "test-raw-bucket"
    s3.create_bucket(Bucket=bucket)

    checkpoint_file = tmp_path / "checkpoint.json"
    config = ConsumerConfig(
        bootstrap_servers="localhost:9092",
        topic="stock-market-data",
        group_id="stock-s3-consumer",
        aws_region="us-east-1",
        s3_raw_bucket=bucket,
        batch_size=2,
        batch_timeout_seconds=60,
        checkpoint_file=str(checkpoint_file),
    )
    fake_kafka = FakeKafkaConsumer()
    app = StockS3Consumer(config=config, kafka_consumer=fake_kafka, s3_client=s3)

    msg1 = FakeKafkaMessage(
        json.dumps({"symbol": "AAPL", "timestamp": "2026-12-04T15:32:00Z", "close": 345.0}).encode("utf-8"),
        offset=10,
    )
    msg2 = FakeKafkaMessage(b"{not-valid-json", offset=11)

    app.process_message(msg1)
    assert not app.should_flush()
    app.process_message(msg2)
    assert app.should_flush()

    written_keys = app.flush()

    assert len(written_keys) == 2
    assert any(k.startswith("raw/year=2026/month=12/day=04/hour=15/stock_data_2026-12-04-15-32") for k in written_keys)
    assert any(k.startswith("dlq/") for k in written_keys)
    assert len(fake_kafka.committed) == 1

    cp = load_checkpoint(str(checkpoint_file))
    assert cp["total_records_written"] == 1
    assert cp["offsets"]["stock-market-data:0"] == 12
