"""Real-time stock market Kafka producer using yfinance.

Continuously polls Yahoo Finance for configured equity symbols on a fixed
interval, enriches each quote with price_change and price_change_pct, and
publishes JSON records to an Apache Kafka topic with delivery guarantees.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import threading
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Protocol

import yfinance as yf
from confluent_kafka import KafkaError, KafkaException, Producer
from dotenv import load_dotenv

from src.common.cloud import build_kafka_security_config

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


def configure_logging(level: str | None = None) -> logging.Logger:
    """Configure structured console logging for the producer."""
    resolved_level = (level or os.getenv("LOG_LEVEL", "INFO")).upper()
    logging.basicConfig(
        level=getattr(logging, resolved_level, logging.INFO),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )
    return logging.getLogger("stock_producer")


logger = configure_logging()


class KafkaProducerLike(Protocol):
    """Minimal interface expected from a Kafka producer instance."""

    def produce(
        self,
        topic: str,
        value: bytes,
        key: bytes | None = None,
        on_delivery: Callable[[Any, Any], None] | None = None,
    ) -> None: ...

    def poll(self, timeout: float = 0.0) -> int: ...

    def flush(self, timeout: float = 10.0) -> int: ...


@dataclass(frozen=True, slots=True)
class ProducerConfig:
    """Runtime configuration loaded from environment variables."""

    bootstrap_servers: str
    topic: str
    fetch_interval_seconds: int
    symbols: tuple[str, ...]
    max_retries: int = 3
    retry_base_delay_seconds: float = 2.0

    @classmethod
    def from_env(cls) -> ProducerConfig:
        """Load configuration from environment variables with safe defaults."""
        load_dotenv()
        raw_symbols = os.getenv("STOCK_SYMBOLS", ",".join(DEFAULT_SYMBOLS))
        symbols = tuple(
            sym.strip().upper() for sym in raw_symbols.split(",") if sym.strip()
        )
        if not symbols:
            symbols = DEFAULT_SYMBOLS

        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            topic=os.getenv("KAFKA_TOPIC", "stock-market-data"),
            fetch_interval_seconds=max(
                1, int(os.getenv("FETCH_INTERVAL_SECONDS", "30"))
            ),
            symbols=symbols,
            max_retries=max(1, int(os.getenv("MAX_RETRIES", "3"))),
            retry_base_delay_seconds=max(
                0.1, float(os.getenv("RETRY_BASE_DELAY_SECONDS", "2.0"))
            ),
        )


@dataclass(frozen=True, slots=True)
class StockQuote:
    """Canonical stock quote payload published to Kafka."""

    symbol: str
    timestamp: str
    open: float
    high: float
    low: float
    close: float
    volume: int
    previous_close: float
    price_change: float
    price_change_pct: float

    def to_json_bytes(self) -> bytes:
        """Serialize the quote to UTF-8 encoded JSON bytes."""
        return json.dumps(asdict(self), separators=(",", ":")).encode("utf-8")


def _safe_float(value: Any, field_name: str, symbol: str) -> float:
    """Convert numeric field to float and reject NaN/None values."""
    if value is None:
        raise ValueError(f"Missing required numeric field '{field_name}' for {symbol}")
    numeric = float(value)
    if numeric != numeric:  # NaN check without math import overhead
        raise ValueError(f"NaN value in field '{field_name}' for {symbol}")
    return numeric


def _safe_int(value: Any, default: int = 0) -> int:
    """Convert volume to non-negative int, treating NaN/None as default."""
    if value is None:
        return default
    numeric = float(value)
    if numeric != numeric:
        return default
    return max(0, int(numeric))


def compute_price_metrics(close: float, previous_close: float) -> tuple[float, float]:
    """Compute price_change and price_change_pct from close and previous_close.

    Returns (price_change, price_change_pct) rounded to 4 decimal places.
    """
    price_change = round(close - previous_close, 4)
    if previous_close == 0:
        price_change_pct = 0.0
    else:
        price_change_pct = round(((close - previous_close) / previous_close) * 100.0, 4)
    return price_change, price_change_pct


def build_stock_quote(
    symbol: str,
    open_price: float,
    high_price: float,
    low_price: float,
    close_price: float,
    volume: int,
    previous_close: float,
    timestamp: str | None = None,
) -> StockQuote:
    """Build a validated StockQuote with derived price change metrics."""
    if close_price <= 0:
        raise ValueError(f"Invalid close price {close_price} for {symbol}")
    if previous_close < 0:
        raise ValueError(f"Invalid previous_close {previous_close} for {symbol}")

    ts = timestamp or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    price_change, price_change_pct = compute_price_metrics(close_price, previous_close)

    return StockQuote(
        symbol=symbol.upper(),
        timestamp=ts,
        open=round(open_price, 4),
        high=round(high_price, 4),
        low=round(low_price, 4),
        close=round(close_price, 4),
        volume=max(0, int(volume)),
        previous_close=round(previous_close, 4),
        price_change=price_change,
        price_change_pct=price_change_pct,
    )


def fetch_symbol_quote(symbol: str) -> StockQuote:
    """Fetch the latest stock quote for a single symbol using yfinance.

    Uses 1-minute intraday history for OHLCV combined with fast_info for
    previous_close and live lastPrice when available.
    """
    ticker = yf.Ticker(symbol)
    fast_info = ticker.fast_info

    hist = ticker.history(period="1d", interval="1m")
    if hist is None or hist.empty:
        hist = ticker.history(period="5d", interval="1m")

    previous_close_raw = fast_info.get("previousClose") or fast_info.get(
        "regularMarketPreviousClose"
    )

    if hist is not None and not hist.empty:
        latest = hist.iloc[-1]
        open_val = _safe_float(latest.get("Open"), "open", symbol)
        high_val = _safe_float(latest.get("High"), "high", symbol)
        low_val = _safe_float(latest.get("Low"), "low", symbol)
        bar_close = _safe_float(latest.get("Close"), "close", symbol)
        live_last = fast_info.get("lastPrice")
        close_val = (
            _safe_float(live_last, "lastPrice", symbol)
            if live_last is not None and float(live_last) > 0
            else bar_close
        )
        volume_val = _safe_int(
            latest.get("Volume"),
            default=_safe_int(fast_info.get("lastVolume"), default=0),
        )
        if previous_close_raw is None and len(hist) > 1:
            previous_close_raw = hist.iloc[0].get("Open")
    else:
        open_val = _safe_float(fast_info.get("open"), "open", symbol)
        high_val = _safe_float(fast_info.get("dayHigh"), "high", symbol)
        low_val = _safe_float(fast_info.get("dayLow"), "low", symbol)
        close_val = _safe_float(fast_info.get("lastPrice"), "close", symbol)
        volume_val = _safe_int(fast_info.get("lastVolume"), default=0)

    previous_close = _safe_float(previous_close_raw, "previous_close", symbol)

    return build_stock_quote(
        symbol=symbol,
        open_price=open_val,
        high_price=high_val,
        low_price=low_val,
        close_price=close_val,
        volume=volume_val,
        previous_close=previous_close,
    )


def fetch_with_retry(
    symbol: str,
    max_retries: int = 3,
    base_delay_seconds: float = 2.0,
    fetcher: Callable[[str], StockQuote] = fetch_symbol_quote,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> StockQuote | None:
    """Fetch quote for a symbol with exponential backoff on transient failures.

    Returns None if all retry attempts fail so the caller can continue safely.
    """
    for attempt in range(1, max_retries + 1):
        try:
            return fetcher(symbol)
        except Exception as exc:  # noqa: BLE001 - isolate per-symbol yfinance failures
            if attempt >= max_retries:
                logger.error(
                    "Failed to fetch %s after %d attempts: %s",
                    symbol,
                    max_retries,
                    exc,
                )
                return None
            delay = base_delay_seconds * (2 ** (attempt - 1))
            logger.warning(
                "Attempt %d/%d failed for %s (%s); retrying in %.1fs",
                attempt,
                max_retries,
                symbol,
                exc,
                delay,
            )
            sleep_fn(delay)
    return None


def create_kafka_producer(bootstrap_servers: str) -> Producer:
    """Create a configured confluent_kafka Producer with durability guarantees."""
    conf: dict[str, Any] = {
        "bootstrap.servers": bootstrap_servers,
        "acks": "all",
        "retries": 3,
        "linger.ms": 100,
        "enable.idempotence": True,
        "compression.type": "snappy",
        "socket.timeout.ms": 10000,
        "message.timeout.ms": 30000,
    }
    conf.update(build_kafka_security_config())
    return Producer(conf)


def _delivery_callback(err: KafkaError | None, msg: Any) -> None:
    """Handle asynchronous Kafka delivery report callbacks."""
    if err is not None:
        logger.error(
            "Kafka delivery failed for topic=%s key=%s: %s",
            msg.topic() if msg else "unknown",
            msg.key().decode("utf-8") if msg and msg.key() else "unknown",
            err,
        )
    else:
        logger.debug(
            "Delivered record to %s [partition=%d] @ offset=%d",
            msg.topic(),
            msg.partition(),
            msg.offset(),
        )


def publish_quote(
    producer: KafkaProducerLike,
    topic: str,
    quote: StockQuote,
) -> None:
    """Publish a single StockQuote to Kafka, flushing on BufferError."""
    payload = quote.to_json_bytes()
    key = quote.symbol.encode("utf-8")
    try:
        producer.produce(
            topic=topic,
            key=key,
            value=payload,
            on_delivery=_delivery_callback,
        )
    except BufferError:
        logger.warning("Kafka producer queue full; flushing before retry")
        producer.flush(timeout=10.0)
        producer.produce(
            topic=topic,
            key=key,
            value=payload,
            on_delivery=_delivery_callback,
        )
    producer.poll(0)


def run_poll_cycle(
    producer: KafkaProducerLike,
    config: ProducerConfig,
    fetcher: Callable[[str], StockQuote] = fetch_symbol_quote,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> int:
    """Execute one fetch-and-publish cycle across all configured symbols.

    Returns the count of successfully produced messages in this cycle.
    """
    sent_count = 0
    for symbol in config.symbols:
        quote = fetch_with_retry(
            symbol=symbol,
            max_retries=config.max_retries,
            base_delay_seconds=config.retry_base_delay_seconds,
            fetcher=fetcher,
            sleep_fn=sleep_fn,
        )
        if quote is None:
            continue
        try:
            publish_quote(producer, config.topic, quote)
            sent_count += 1
            logger.info(
                "Published %s | close=%.2f | change=%+.2f (%+.2f%%) | vol=%d",
                quote.symbol,
                quote.close,
                quote.price_change,
                quote.price_change_pct,
                quote.volume,
            )
        except KafkaException as exc:
            logger.error("Kafka error publishing %s: %s", quote.symbol, exc)
        except Exception as exc:  # noqa: BLE001 - keep producer alive across cycles
            logger.error("Unexpected error publishing %s: %s", quote.symbol, exc)

    producer.flush(timeout=10.0)
    return sent_count


def run_producer(
    config: ProducerConfig,
    stop_event: threading.Event | None = None,
    symbols_override: Iterable[str] | None = None,
) -> None:
    """Run the continuous stock producer loop until stop_event is set."""
    if symbols_override is not None:
        config = ProducerConfig(
            bootstrap_servers=config.bootstrap_servers,
            topic=config.topic,
            fetch_interval_seconds=config.fetch_interval_seconds,
            symbols=tuple(symbols_override),
            max_retries=config.max_retries,
            retry_base_delay_seconds=config.retry_base_delay_seconds,
        )

    signal_stop = stop_event or threading.Event()
    producer = create_kafka_producer(config.bootstrap_servers)
    logger.info(
        "Starting stock producer | brokers=%s | topic=%s | interval=%ds | symbols=%s",
        config.bootstrap_servers,
        config.topic,
        config.fetch_interval_seconds,
        ",".join(config.symbols),
    )

    try:
        while not signal_stop.is_set():
            cycle_start = time.monotonic()
            sent = run_poll_cycle(producer, config)
            elapsed = time.monotonic() - cycle_start
            logger.info(
                "Cycle complete: %d/%d quotes sent in %.2fs",
                sent,
                len(config.symbols),
                elapsed,
            )
            wait_seconds = max(0.0, config.fetch_interval_seconds - elapsed)
            if wait_seconds > 0:
                signal_stop.wait(timeout=wait_seconds)
    finally:
        logger.info("Flushing Kafka producer before shutdown...")
        remaining = producer.flush(timeout=15.0)
        if remaining > 0:
            logger.warning("%d messages remained unflushed on shutdown", remaining)
        logger.info("Stock producer stopped cleanly.")


def main() -> int:
    """Entry point with OS signal handling."""
    config = ProducerConfig.from_env()
    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame: Any) -> None:
        logger.info("Received signal %d, initiating graceful shutdown...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    try:
        run_producer(config, stop_event=stop_event)
        return 0
    except KeyboardInterrupt:
        stop_event.set()
        return 0
    except Exception as exc:  # noqa: BLE001
        logger.exception("Fatal producer error: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
