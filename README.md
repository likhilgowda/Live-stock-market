<p align="center">
  <img src="assets/logo.png" alt="Live Stock Market Logo" width="460" />
</p>

<h1 align="center">Live Stock Market — Real-Time Kafka Data Pipeline</h1>

<p align="center">
  End-to-end streaming data engineering pipeline: <strong>Yahoo Finance &rarr; Apache Kafka &rarr; AWS S3 / Cloudflare R2 &rarr; AWS Glue (PySpark) &rarr; Amazon Athena &rarr; Trading Terminal (Streamlit) &amp; Amazon QuickSight</strong>.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white" alt="Python 3.11" />
  <img src="https://img.shields.io/badge/Apache%20Kafka-Streaming-231F20?logo=apachekafka&logoColor=white" alt="Apache Kafka" />
  <img src="https://img.shields.io/badge/AWS-S3%20%7C%20Glue%20%7C%20Athena%20%7C%20QuickSight-FF9900?logo=amazonaws&logoColor=white" alt="AWS" />
  <img src="https://img.shields.io/badge/Terraform-IaC-7B42BC?logo=terraform&logoColor=white" alt="Terraform" />
  <img src="https://img.shields.io/badge/Streamlit-Trading%20Terminal-FF4B4B?logo=streamlit&logoColor=white" alt="Streamlit" />
</p>

---

## Architecture & Data Flow

<p align="center">
  <img src="assets/architecture-flow.jpg" alt="Real-Time Stock Market Data Pipeline Architecture" width="100%" />
</p>

<details>
<summary>View ASCII Architecture Diagram</summary>

```text
+-------------------+       30s poll       +-------------------------------+
|  Yahoo Finance    | -------------------> |  Python Producer              |
|  (yfinance API)   |   8 stock symbols    |  src/producer/stock_producer  |
+-------------------+                      |  - acks=all, retries=3        |
                                           |  - linger_ms=100, backoff     |
                                           +---------------+---------------+
                                                           | JSON events
                                                           v
                                           +-------------------------------+
                                           |  Apache Kafka (Docker Local)  |
                                           |  Topic: stock-market-data     |
                                           |  4 partitions | Kafka UI :8080|
                                           |  (Optional Prod: MSK / Aiven) |
                                           +---------------+---------------+
                                                           | 500 msgs / 60s
                                                           v
                                           +-------------------------------+
                                           |  Python S3 Consumer           |
                                           |  src/consumer/s3_consumer     |
                                           |  - Manual commit after S3 PUT |
                                           |  - Checkpointing + Backpress. |
                                           +-------+---------------+-------+
                                                   |               | failed msgs
                                                   v               v
                               +-------------------+--+     +------+------------------+
                               | AWS S3 / R2 (Raw)    |     | AWS S3 / R2 (DLQ)       |
                               | raw/year=/month=/    |     | dlq/year=/month=/       |
                               | day=/hour/*.json     |     | day=/hour/*.json        |
                               | -> Glacier after 90d |     | -> Expire after 30d     |
                               +----------+-----------+     +-------------------------+
                                          |
                                          v
                               +---------------------------------------+
                               |  AWS Glue PySpark ETL Job             |
                               |  src/glue/transform_stocks.py         |
                               |  (or src/etl/free_tier_etl.py)        |
                               |  - Flatten, cast, dedup (sym+ts)      |
                               |  - DQ gate (fail if >5% bad rows)     |
                               |  - 5m & 1h MA, volatility, is_spike   |
                               +------------------+--------------------+
                                                  | Parquet (symbol, date)
                                                  v
                               +---------------------------------------+
                               |  AWS S3 / R2 (Processed Parquet)      |
                               |  processed/symbol=.../date=.../       |
                               +------------------+--------------------+
                                                  | Glue Crawler + Catalog
                                                  v
                               +---------------------------------------+
                               |  Amazon Athena (5 SQL Queries)        |
                               |  stock_market_db.processed_stocks     |
                               +----------+-------------------+--------+
                                          |                   |
                                          v                   v
                               +--------------------+  +-----------------------+
                               | Amazon QuickSight  |  | Streamlit Terminal    |
                               | (6-Visual Spec)    |  | src/dashboard/app.py  |
                               +--------------------+  +-----------------------+
```

</details>

---

## Tracked Equities & Key Features

**Tracked Symbols (8):** `AAPL` · `MSFT` · `GOOGL` · `AMZN` · `TSLA` · `NVDA` · `META` · `NFLX`

- **Resilient Producer (`src/producer/stock_producer.py`):** Polls `yfinance` every 30s, enriches quotes with `price_change` and `price_change_pct`, retries with exponential backoff, handles `BufferError` flushes, and supports `PLAINTEXT`, `SSL`, and `SASL_SSL` brokers.
- **Exactly-Once S3 Consumer (`src/consumer/s3_consumer.py`):** Batches 500 messages or every 60s into Hive-partitioned NDJSON (`raw/year=YYYY/month=MM/day=DD/hour=HH/stock_data_YYYY-MM-DD-HH-MM.json`), commits Kafka offsets **only** after S3 upload succeeds, routes poison/failed payloads to `dlq/`, and writes atomic local checkpoints.
- **Dual-Mode ETL (`src/glue/transform_stocks.py` & `src/etl/free_tier_etl.py`):**
  - **AWS Glue / PySpark** job and **free-tier low-memory Pandas/PyArrow** worker (<50 MB RAM).
  - Enforces a strict data quality gate (drops null/invalid rows and fails if `> 5%` rows are bad), deduplicates by `(symbol, timestamp)`, computes `moving_avg_5min`, `moving_avg_1hour`, `volatility`, and `is_spike` (`|price_change_pct| > 2%`), and writes Snappy Parquet partitioned by `(symbol, date)`.
- **Athena Analytics (`sql/athena/`):** 5 production-ready SQL queries for latest prices, top gainers/losers, hourly volume, volatility ranking, and bullish 1-hour MA crossovers.
- **Trading Terminal UI (`src/dashboard/app.py`) & QuickSight (`dashboards/quicksight/`):** Dark bull-green/bear-red trading terminal with OHLC candlesticks, synced volume, 5m/1h MA overlays, diverging gainers/losers, volatility heatmap, and live scanner table—supporting **Live Yahoo Finance**, **Cloud S3 / R2 Parquet**, and **Local Processed Parquet**.

---

## Project Structure

```text
.
├── assets/
│   ├── logo.png                      # Project logo
│   └── architecture-flow.jpg         # Pipeline architecture diagram
├── .github/workflows/ci.yml          # GitHub Actions CI (pytest, SQL, JSON, Docker checks)
├── .streamlit/config.toml            # Dark trading-terminal Streamlit theme
├── docker/
│   └── docker-compose.yml            # Local Zookeeper, Kafka (:9092), Kafka UI (:8080)
├── deploy/
│   ├── Dockerfile                    # Lightweight worker image (producer/consumer/ETL)
│   ├── docker-compose.free-cloud.yml # 24/7 cloud worker stack (<250 MB RAM)
│   └── DEPLOY.md                     # Step-by-step $0/month cloud deployment guide
├── scripts/
│   └── create_topic.sh               # Creates stock-market-data (4 partitions)
├── src/
│   ├── common/cloud.py               # Shared Kafka TLS/SASL & S3/R2 client factory
│   ├── producer/stock_producer.py    # yfinance -> Kafka producer
│   ├── consumer/s3_consumer.py       # Kafka -> S3/R2 partitioned raw JSON + DLQ
│   ├── glue/transform_stocks.py      # AWS Glue PySpark ETL job
│   ├── etl/free_tier_etl.py          # Low-memory incremental Parquet ETL
│   └── dashboard/
│       ├── app.py                    # Red/green candlestick trading terminal
│       └── requirements.txt          # Lightweight UI dependencies
├── sql/athena/
│   ├── latest_price_per_symbol.sql
│   ├── top_gainers_losers_today.sql
│   ├── hourly_avg_price_volume.sql
│   ├── volatility_analysis.sql
│   └── moving_average_crossover.sql
├── dashboards/quicksight/
│   ├── dashboard_spec.md             # QuickSight dataset, calculated fields & setup
│   └── dashboard_spec.json           # QuickSight 6-visual specification
├── terraform/
│   ├── versions.tf
│   ├── variables.tf
│   ├── main.tf                       # S3 buckets, 90d Glacier rule, IAM, Glue, Athena
│   ├── outputs.tf
│   └── terraform.tfvars.example
├── tests/
│   ├── test_producer.py
│   ├── test_consumer.py
│   ├── test_transform.py
│   ├── test_free_tier_etl.py
│   └── test_dashboard.py
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Quick Start (Local Development)

### 1. Install Dependencies & Configure Environment

> **Java Requirement:** Local PySpark requires **Java 17 or 21**. If Java 24/25 is your default, set `JAVA_HOME` to JDK 17/21 before running PySpark or tests.

```bash
python -m venv .venv
# Linux/macOS:
source .venv/bin/activate
# Windows PowerShell:
# .\.venv\Scripts\Activate.ps1

pip install -r requirements.txt
cp .env.example .env
```

### 2. Start Local Apache Kafka (Docker)

```bash
docker compose -f docker/docker-compose.yml up -d
```

Create the `stock-market-data` topic (4 partitions, replication factor `1` locally; set `KAFKA_ENV=prod` for replication factor `3` on MSK):

```bash
chmod +x scripts/create_topic.sh
./scripts/create_topic.sh
```

<details>
<summary>Windows PowerShell topic creation command</summary>

```powershell
docker exec stock-kafka kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic stock-market-data --partitions 4 --replication-factor 1
```

</details>

Open **Kafka UI** at `http://localhost:8080`.

### 3. Run Producer, Consumer & ETL

```bash
# Terminal 1: S3 / R2 Consumer
python -m src.consumer.s3_consumer

# Terminal 2: Stock Producer (30s interval)
python -m src.producer.stock_producer

# Run PySpark transformation locally
python -m src.glue.transform_stocks --RAW_S3_PATH data/raw --PROCESSED_S3_PATH data/processed
```

### 4. Launch the Trading Terminal Dashboard

```bash
streamlit run src/dashboard/app.py
```

Open `http://localhost:8501` and switch between **Live Yahoo Finance (`yfinance`)**, **Cloud S3 / R2 Parquet**, and **Local Processed Parquet**.

---

## Cloud Deployment

### Option A: Streamlit Community Cloud ($0 Forever Live Link)

1. Push this repository to GitHub.
2. Go to **[share.streamlit.io](https://share.streamlit.io)** &rarr; **Create app** &rarr; set Main file path to `src/dashboard/app.py`.
3. *(Optional)* Add S3 or Cloudflare R2 read-only credentials under **Settings &rarr; Secrets** to enable **Cloud S3 / R2 Parquet** alongside **Live Yahoo Finance**:
   ```toml
   AWS_REGION = "us-east-1"
   S3_ENDPOINT_URL = ""
   AWS_ACCESS_KEY_ID = "<YOUR_READ_ONLY_ACCESS_KEY>"
   AWS_SECRET_ACCESS_KEY = "<YOUR_READ_ONLY_SECRET_KEY>"
   S3_PROCESSED_BUCKET = "<YOUR_PROCESSED_BUCKET>"
   ```

For a complete **$0/month 24/7 streaming architecture** (**Aiven Free Kafka + Cloudflare R2 + GCP Always-Free `e2-micro` + Streamlit Cloud**), see [deploy/DEPLOY.md](deploy/DEPLOY.md).

### Option B: AWS Infrastructure via Terraform

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars
terraform init
terraform plan
terraform apply
```

Trigger Glue ETL and Crawler on AWS:

```bash
aws glue start-job-run --job-name stock-market-pipeline-dev-transform-stocks
aws glue start-crawler --name stock-market-pipeline-dev-crawler
```

Run analytical queries in **Amazon Athena** (`stock_market_db.processed_stocks`) from `sql/athena/`, or import the 6-visual dashboard into **Amazon QuickSight** via [dashboards/quicksight/dashboard_spec.md](dashboards/quicksight/dashboard_spec.md).

---

## Cost Breakdown

| Component | Local / Zero-Budget Mode | Full AWS Production Mode |
| :--- | :--- | :--- |
| **Kafka Streaming** | **$0/mo** (Docker locally or Aiven Free Kafka) | ~$45–$75+/mo (AWS MSK Serverless, disabled by default) |
| **Stock Feed (`yfinance`)** | **$0/mo** | **$0/mo** (rate-limited; use licensed feed for SLA) |
| **Object Storage** | **$0/mo** (Cloudflare R2 10 GB free, $0 egress) | ~$0.023/GB S3 Standard &rarr; $0.0036/GB Glacier after 90d |
| **ETL Processing** | **$0/mo** (`free_tier_etl.py` or local PySpark) | ~$0.44/DPU-hr (2&times; G.1X Glue on-demand &approx; $0.03/run) |
| **Analytics & UI** | **$0/mo** (Streamlit Community Cloud) | Athena $5/TB scanned + QuickSight $24/mo Author |

---

## Automated Tests

```bash
pytest -v
```

Covers producer retries & `yfinance` schema mapping, S3 consumer batching/DLQ/offset commits (`moto`), PySpark Glue window/DQ/dedup transforms, free-tier incremental ETL, and dashboard Parquet loaders.
