"""Unit tests for src/producer/stock_producer.py using mocked yfinance & Kafka."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest

from src.producer.stock_producer import (
    DEFAULT_SYMBOLS,
    ProducerConfig,
    StockQuote,
    build_stock_quote,
    compute_price_metrics,
    fetch_symbol_quote,
    fetch_with_retry,
    publish_quote,
    run_poll_cycle,
)


class FakeProducer:
    """In-memory fake Kafka producer matching KafkaProducerLike."""

    def __init__(self, fail_first_buffer: bool = False) -> None:
        self.messages: list[dict[str, object]] = []
        self.flushed_count = 0
        self.poll_count = 0
        self._fail_first_buffer = fail_first_buffer

    def produce(self, topic: str, value: bytes, key: bytes | None = None, on_delivery=None) -> None:
        if self._fail_first_buffer:
            self._fail_first_buffer = False
            raise BufferError("Local: Queue full")
        self.messages.append(
            {
                "topic": topic,
                "key": key.decode("utf-8") if key else None,
                "value": json.loads(value.decode("utf-8")),
            }
        )

    def poll(self, timeout: float = 0.0) -> int:
        self.poll_count += 1
        return 0

    def flush(self, timeout: float = 10.0) -> int:
        self.flushed_count += 1
        return 0


def test_default_symbols_count_and_tickers() -> None:
    assert DEFAULT_SYMBOLS == (
        "AAPL",
        "MSFT",
        "GOOGL",
        "AMZN",
        "TSLA",
        "NVDA",
        "META",
        "NFLX",
    )


def test_compute_price_metrics() -> None:
    change, pct = compute_price_metrics(close=210.0, previous_close=200.0)
    assert change == 10.0
    assert pct == 5.0

    neg_change, neg_pct = compute_price_metrics(close=195.0, previous_close=200.0)
    assert neg_change == -5.0
    assert neg_pct == -2.5

    zero_change, zero_pct = compute_price_metrics(close=100.0, previous_close=0.0)
    assert zero_change == 100.0
    assert zero_pct == 0.0


def test_build_stock_quote_rejects_invalid_prices() -> None:
    with pytest.raises(ValueError, match="Invalid close price"):
        build_stock_quote("AAPL", 100.0, 102.0, 99.0, 0.0, 1000, 100.0)

    with pytest.raises(ValueError, match="Invalid previous_close"):
        build_stock_quote("AAPL", 100.0, 102.0, 99.0, 101.0, 1000, -1.0)


def test_fetch_symbol_quote_uses_yfinance_history_and_fast_info(mocker) -> None:
    hist_df = pd.DataFrame(
        {
            "Open": [346.32],
            "High": [347.10],
            "Low": [345.50],
            "Close": [346.90],
            "Volume": [672401],
        },
        index=pd.to_datetime(["2026-12-04 15:59:00-05:00"]),
    )
    mock_ticker = SimpleNamespace(
        fast_info={"previousClose": 340.0, "lastPrice": 346.80, "lastVolume": 672401},
        history=MagicMock(return_value=hist_df),
    )
    mocker.patch("src.producer.stock_producer.yf.Ticker", return_value=mock_ticker)

    quote = fetch_symbol_quote("AAPL")

    assert isinstance(quote, StockQuote)
    assert quote.symbol == "AAPL"
    assert quote.open == 346.32
    assert quote.high == 347.10
    assert quote.low == 345.50
    assert quote.close == 346.80
    assert quote.volume == 672401
    assert quote.previous_close == 340.0
    assert quote.price_change == 6.8
    assert quote.price_change_pct == 2.0


def test_fetch_symbol_quote_falls_back_to_fast_info_when_history_empty(mocker) -> None:
    mock_ticker = SimpleNamespace(
        fast_info={
            "open": 500.0,
            "dayHigh": 510.0,
            "dayLow": 495.0,
            "lastPrice": 505.0,
            "lastVolume": 120000,
            "previousClose": 500.0,
        },
        history=MagicMock(return_value=pd.DataFrame()),
    )
    mocker.patch("src.producer.stock_producer.yf.Ticker", return_value=mock_ticker)

    quote = fetch_symbol_quote("MSFT")
    assert quote.symbol == "MSFT"
    assert quote.close == 505.0
    assert quote.price_change == 5.0
    assert quote.price_change_pct == 1.0


def test_fetch_with_retry_exponential_backoff_and_recovery() -> None:
    sleep_calls: list[float] = []
    attempts = {"count": 0}

    def flaky_fetcher(sym: str) -> StockQuote:
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise ConnectionError("Yahoo Finance 429 rate limit")
        return build_stock_quote(sym, 100.0, 101.0, 99.0, 100.5, 500, 100.0, timestamp="2026-12-04T15:00:00Z")

    quote = fetch_with_retry(
        "NVDA",
        max_retries=3,
        base_delay_seconds=2.0,
        fetcher=flaky_fetcher,
        sleep_fn=sleep_calls.append,
    )

    assert quote is not None
    assert quote.symbol == "NVDA"
    assert sleep_calls == [2.0, 4.0]


def test_fetch_with_retry_returns_none_after_exhausting_retries() -> None:
    sleep_calls: list[float] = []

    def always_fail(_sym: str) -> StockQuote:
        raise TimeoutError("Network timeout")

    quote = fetch_with_retry(
        "TSLA",
        max_retries=3,
        base_delay_seconds=1.0,
        fetcher=always_fail,
        sleep_fn=sleep_calls.append,
    )

    assert quote is None
    assert sleep_calls == [1.0, 2.0]


def test_publish_quote_handles_buffer_error_with_flush() -> None:
    producer = FakeProducer(fail_first_buffer=True)
    quote = build_stock_quote("META", 600.0, 605.0, 598.0, 603.0, 1000, 600.0, timestamp="2026-12-04T15:00:00Z")

    publish_quote(producer, "stock-market-data", quote)

    assert producer.flushed_count == 1
    assert len(producer.messages) == 1
    assert producer.messages[0]["key"] == "META"


def test_run_poll_cycle_continues_when_one_symbol_fails() -> None:
    producer = FakeProducer()
    config = ProducerConfig(
        bootstrap_servers="localhost:9092",
        topic="stock-market-data",
        fetch_interval_seconds=30,
        symbols=DEFAULT_SYMBOLS,
        max_retries=2,
        retry_base_delay_seconds=0.01,
    )

    def selective_fetcher(symbol: str) -> StockQuote:
        if symbol == "NFLX":
            raise RuntimeError("Simulated yfinance failure for NFLX")
        return build_stock_quote(
            symbol=symbol,
            open_price=100.0,
            high_price=105.0,
            low_price=99.0,
            close_price=102.0,
            volume=10000,
            previous_close=100.0,
            timestamp="2026-12-04T15:30:00Z",
        )

    sent = run_poll_cycle(
        producer=producer,
        config=config,
        fetcher=selective_fetcher,
        sleep_fn=lambda _d: None,
    )

    assert sent == 7
    assert len(producer.messages) == 7
    assert producer.flushed_count == 1
    sent_symbols = {msg["key"] for msg in producer.messages}
    assert "NFLX" not in sent_symbols
    assert "AAPL" in sent_symbols
