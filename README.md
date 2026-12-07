# Real-Time Stock Market Kafka Pipeline

An end-to-end streaming data engineering pipeline that ingests live stock market quotes for 8 major tech equities (`AAPL`, `MSFT`, `GOOGL`, `AMZN`, `TSLA`, `NVDA`, `META`, `NFLX`) via Yahoo Finance (`yfinance`), streams them through Apache Kafka, lands partitioned raw JSON into AWS S3, transforms and enriches them with AWS Glue (PySpark), catalogs and queries them via Amazon Athena, and visualizes insights in Amazon QuickSight or a free local Streamlit dashboard.

---

## Architecture Diagram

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
                                           |  (Optional Prod: MSK)         |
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
                               | AWS S3 (Raw JSON)    |     | AWS S3 (Dead-Letter)    |
                               | raw/year=/month=/    |     | dlq/year=/month=/       |
                               | day=/hour/*.json     |     | day=/hour/*.json        |
                               | -> Glacier after 90d |     | -> Expire after 30d     |
                               +----------+-----------+     +-------------------------+
                                          |
                                          v
                               +---------------------------------------+
                               |  AWS Glue PySpark ETL Job             |
                               |  src/glue/transform_stocks.py         |
                               |  - Flatten, cast, dedup (sym+ts)      |
                               |  - DQ gate (fail if >5% bad rows)     |
                               |  - 5m & 1h MA, volatility, is_spike   |
                               +------------------+--------------------+
                                                  | Parquet (symbol, date)
                                                  v
                               +---------------------------------------+
                               |  AWS S3 (Processed Parquet)           |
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
                               | Amazon QuickSight  |  | Local Streamlit UI    |
                               | (6-Visual Spec)    |  | src/dashboard/app.py  |
                               +--------------------+  +-----------------------+
```

---

## Project Structure

```text
.
├── docker/
│   └── docker-compose.yml              # Zookeeper, Kafka, Kafka UI (local dev)
├── scripts/
│   └── create_topic.sh                 # Creates stock-market-data (4 partitions)
├── src/
│   ├── producer/
│   │   └── stock_producer.py           # yfinance -> Kafka producer with retries
│   ├── consumer/
│   │   └── s3_consumer.py              # Kafka -> S3 partitioned JSON + DLQ + checkpoint
│   ├── glue/
│   │   └── transform_stocks.py         # PySpark ETL (Glue & local mode compatible)
│   └── dashboard/
│       └── app.py                      # Free local Streamlit dashboard (6 visuals)
├── sql/
│   └── athena/
│       ├── latest_price_per_symbol.sql
│       ├── top_gainers_losers_today.sql
│       ├── hourly_avg_price_volume.sql
│       ├── volatility_analysis.sql
│       └── moving_average_crossover.sql
├── dashboards/
│   └── quicksight/
│       ├── dashboard_spec.md           # Dataset, calculated fields, import guide
│       └── dashboard_spec.json         # QuickSight dashboard definition
├── terraform/
│   ├── versions.tf                     # Terraform & AWS provider config
│   ├── variables.tf                    # Input parameters
│   ├── main.tf                         # S3 buckets, Glacier lifecycle, IAM, Glue, Athena
│   ├── outputs.tf                      # Bucket names, ARNs, Glue & Athena outputs
│   └── terraform.tfvars.example
├── tests/
│   ├── test_producer.py                # Mocked yfinance & producer resilience tests
│   ├── test_consumer.py                # Moto S3 batching, DLQ & offset commit tests
│   └── test_transform.py               # PySpark moving avg, dedup & DQ threshold tests
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

---

## 1. Prerequisites & Environment Setup

- **Python 3.11+**
- **Docker & Docker Compose** (for local Kafka)
- **Terraform >= 1.5** & **AWS CLI v2** (for cloud deployment)
- **Java 17 or 21** (required if running PySpark transformations or tests locally; if Java 24+ is installed globally, set `JAVA_HOME` to a JDK 17/21 installation)

Install Python dependencies and configure environment variables:

```bash
python -m venv .venv
# Linux/macOS:
source .venv/bin/activate
# Windows PowerShell:
# .\.venv\Scripts\Activate.ps1

pip install -r requirements.txt
cp .env.example .env
```

---

## 2. Start Local Kafka with Docker Compose

Local Kafka runs Zookeeper, Kafka Broker (`localhost:9092`), and Kafka UI (`http://localhost:8080`) at zero cloud cost:

```bash
docker compose -f docker/docker-compose.yml up -d
```

Verify containers are healthy:

```bash
docker compose -f docker/docker-compose.yml ps
```

Create the `stock-market-data` topic (4 partitions, replication factor 1 locally; set `KAFKA_ENV=prod` for replication factor 3 on MSK):

```bash
chmod +x scripts/create_topic.sh
./scripts/create_topic.sh
```

On Windows PowerShell without Git Bash, run:

```powershell
docker exec stock-kafka kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic stock-market-data --partitions 4 --replication-factor 1
```

Open **Kafka UI** at `http://localhost:8080` to inspect brokers, topics, partitions, and live messages.

---

## 3. Deploy AWS Infrastructure with Terraform

Deploy S3 buckets (`raw`, `processed`, `athena-results`), 90-day Glacier lifecycle rule, IAM role, Glue Database, Glue Table, Glue Crawler, Glue ETL Job, and Athena Workgroup:

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars
terraform init
terraform plan
terraform apply
```

Copy the outputted bucket names into your `.env` file (`S3_RAW_BUCKET`, `S3_PROCESSED_BUCKET`, `S3_ATHENA_RESULTS_BUCKET`).

> **Cost-Saving Note on MSK:** `enable_msk_serverless` defaults to `false` in `terraform/variables.tf` so you use free local Docker Kafka during development. For production, set `enable_msk_serverless = true` with private `msk_subnet_ids` and `msk_security_group_ids`.

---

## 4. Run the Producer & S3 Consumer

Start the **S3 Consumer** in Terminal 1 (batches 500 messages or flushes every 60 seconds, committing Kafka offsets only after S3 succeeds):

```bash
python -m src.consumer.s3_consumer
```

Start the **Stock Producer** in Terminal 2 (fetches live quotes every 30 seconds for all 8 symbols):

```bash
python -m src.producer.stock_producer
```

---

## 5. Run the AWS Glue Transformation Job

### Option A: Run on AWS Glue
Trigger the Terraform-provisioned Glue Job and Crawler via AWS CLI:

```bash
aws glue start-job-run --job-name stock-market-pipeline-dev-transform-stocks
aws glue start-crawler --name stock-market-pipeline-dev-crawler
```

### Option B: Run Locally with PySpark
You can run the exact same ETL script locally on sample or downloaded JSON files:

```bash
python -m src.glue.transform_stocks \
  --RAW_S3_PATH data/raw \
  --PROCESSED_S3_PATH data/processed
```

---

## 6. Query in Amazon Athena

1. Open the **Amazon Athena Console** and select workgroup `stock-market-pipeline-dev-workgroup`.
2. Select database `stock_market_db` and verify table `processed_stocks` is listed.
3. Run any of the 5 ready-to-use analytical queries in `sql/athena/`:
   - `sql/athena/latest_price_per_symbol.sql` — Latest close price and rolling averages per symbol
   - `sql/athena/top_gainers_losers_today.sql` — Today's top gainers and losers sorted by `price_change_pct`
   - `sql/athena/hourly_avg_price_volume.sql` — Hourly average close price and total volume
   - `sql/athena/volatility_analysis.sql` — Symbols ranked by max intraday volatility (`high - low`)
   - `sql/athena/moving_average_crossover.sql` — Bullish crossovers where `close` crosses above `moving_avg_1hour`

---

## 7. View the Analytics Dashboard

### Option A: Zero-Budget ($0/month) 24/7 Cloud Deployment (No Oracle Required)

See the complete step-by-step deployment guide in [deploy/DEPLOY.md](deploy/DEPLOY.md) for running continuously at **$0/month** using **Aiven Free Kafka + Cloudflare R2 + GCP Always-Free `e2-micro` + Streamlit Community Cloud**.

### Option B: Local Streamlit Dashboard (Free)

Launch the 6-visual interactive dashboard locally (supports Live Yahoo Finance, Local Parquet, or S3/R2 Parquet):

```bash
streamlit run src/dashboard/app.py
```

### Option C: Amazon QuickSight

Follow the step-by-step setup and import instructions in `dashboards/quicksight/dashboard_spec.md` using `dashboards/quicksight/dashboard_spec.json`.

---

## 8. Cost Estimate (Development vs Production)

| Component | Local / Low-Cost Dev Mode | Optional Production Mode |
| :--- | :--- | :--- |
| **Kafka Streaming** | **$0 / month** (Docker Compose locally) | **~$45–$75+ / month** (AWS MSK Serverless: $0.75/hr cluster + $0.10/GB ingestion, or MSK Express) |
| **Yahoo Finance (`yfinance`)** | **$0 / month** | **$0 / month** (rate-limited; consider licensed market feed for commercial SLA) |
| **AWS S3 Storage** | **~$0.023 / GB-month** (Standard) -> **$0.0036 / GB-month** (Glacier after 90 days) | Same tiered lifecycle |
| **AWS Glue PySpark** | **$0** when run locally; **~$0.44 / DPU-hour** on AWS (2x G.1X = $0.88/hr; a 2-min hourly run costs ~$0.03) | ~$20–$40 / month for hourly scheduled runs |
| **Amazon Athena** | **$5 / TB scanned** (Parquet + `(symbol, date)` partitions keep scans in MBs = **<$0.05/month**) | ~$1–$5 / month |
| **Dashboard** | **$0 / month** (Local Streamlit) | **$24 / month** (QuickSight Author) + **$0.30/session** or **$3/mo** Reader |

---

## 9. Running Automated Tests

```bash
pytest -v
```
