# Zero-Budget ($0/month) Cloud Deployment Guide

This guide deploys the **complete live 30-second streaming pipeline** with **$0/month recurring cost** (no Oracle Cloud required, no surprise AWS bills):

```text
yfinance (30s) -> Python Producer (GCP e2-micro)
                     |
                     v
            Aiven Free Kafka ($0/mo)
                     |
                     v
            Python S3 Consumer (GCP e2-micro) -> Cloudflare R2 Raw ($0/mo, $0 egress)
                                                     |
                                                     v
                                        Lightweight ETL (GCP e2-micro) -> Cloudflare R2 Parquet
                                                                              |
                                                                              v
                                                        Streamlit Community Cloud ($0/mo HTTPS URL)
```

---

## Step 1: Push Project to GitHub

1. Create a new empty repository on GitHub (e.g., `stock-market-kafka-pipeline`).
2. From the project root:
   ```bash
   git add .
   git commit -m "Initial stock market Kafka real-time pipeline"
   git branch -M main
   git remote add origin https://github.com/<YOUR_USERNAME>/stock-market-kafka-pipeline.git
   git push -u origin main
   ```
   > `.env`, `.streamlit/secrets.toml`, and `certs/` are already gitignored so secrets are never pushed.

---

## Step 2: Create Free Managed Kafka (Aiven — $0/month, No Card)

1. Sign up at **https://aiven.io** and create a **Free Plan** Apache Kafka service.
2. Create topic `stock-market-data` (4 partitions, retention 24h).
3. Download the 3 SSL files (`ca.pem`, `service.cert`, `service.key`) or enable SASL and note the **Service URI** (e.g., `kafka-xxxx.aivencloud.com:12345`).

---

## Step 3: Create Free Object Storage (Cloudflare R2 — $0/month, $0 Egress)

1. In Cloudflare Dashboard -> **R2 Object Storage**, create two buckets:
   - `stock-market-raw`
   - `stock-market-processed`
2. Create an **R2 API Token** with **Object Read & Write** permissions and note:
   - `S3_ENDPOINT_URL` (`https://<ACCOUNT_ID>.r2.cloudflarestorage.com`)
   - `AWS_ACCESS_KEY_ID`
   - `AWS_SECRET_ACCESS_KEY`

---

## Step 4: Launch Always-Free Compute VM (Google Cloud `e2-micro` — $0/month)

> **CRITICAL FREE-TIER RULES** (to keep the monthly bill at `$0.00`):
> - **Region:** `us-central1`, `us-west1`, or `us-east1` **only**
> - **Machine Type:** `e2-micro`
> - **Boot Disk:** **Standard persistent disk**, `30 GB` (do NOT leave it on Balanced/SSD)
> - **Networking -> Network Service Tier:** **Standard**

1. SSH into the GCP `e2-micro` VM and install Docker + Docker Compose:
   ```bash
   sudo apt-get update && sudo apt-get install -y docker.io docker-compose-v2 git
   sudo usermod -aG docker $USER
   # Log out and back in so docker works without sudo
   ```
2. Add 1 GB swap (safety buffer for builds on a 1 GB RAM VM):
   ```bash
   sudo fallocate -l 1G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile && sudo swapon /swapfile
   echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
   ```
3. Clone your repo, place Aiven certs in `certs/`, and configure `.env`:
   ```bash
   git clone https://github.com/<YOUR_USERNAME>/stock-market-kafka-pipeline.git
   cd stock-market-kafka-pipeline
   cp .env.example .env
   mkdir -p certs
   # Copy ca.pem, service.cert, service.key into ./certs/
   ```
   Update `.env`:
   ```env
   KAFKA_BOOTSTRAP_SERVERS=<AIVEN_SERVICE_URI>
   KAFKA_TOPIC=stock-market-data
   KAFKA_SECURITY_PROTOCOL=SSL
   KAFKA_SSL_CA_LOCATION=/app/certs/ca.pem
   KAFKA_SSL_CERT_LOCATION=/app/certs/service.cert
   KAFKA_SSL_KEY_LOCATION=/app/certs/service.key

   AWS_REGION=auto
   S3_ENDPOINT_URL=https://<ACCOUNT_ID>.r2.cloudflarestorage.com
   AWS_ACCESS_KEY_ID=<R2_ACCESS_KEY>
   AWS_SECRET_ACCESS_KEY=<R2_SECRET_KEY>
   S3_RAW_BUCKET=stock-market-raw
   S3_PROCESSED_BUCKET=stock-market-processed
   ```
4. Start the 24/7 pipeline containers (`restart: unless-stopped`):
   ```bash
   docker compose -f deploy/docker-compose.free-cloud.yml up -d --build
   docker compose -f deploy/docker-compose.free-cloud.yml logs -f
   ```

---

## Step 5: Deploy Live Public Dashboard (Streamlit Community Cloud — $0/month)

1. Go to **https://share.streamlit.io** and sign in with GitHub.
2. Click **Create app -> Yup, I have an app**:
   - **Repository:** `<YOUR_USERNAME>/stock-market-kafka-pipeline`
   - **Branch:** `main`
   - **Main file path:** `src/dashboard/app.py`
3. Open **Advanced settings -> Secrets** and paste:
   ```toml
   AWS_REGION = "auto"
   S3_ENDPOINT_URL = "https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
   AWS_ACCESS_KEY_ID = "<R2_READ_ONLY_KEY>"
   AWS_SECRET_ACCESS_KEY = "<R2_READ_ONLY_SECRET>"
   S3_PROCESSED_BUCKET = "stock-market-processed"
   ```
   *(If you skip R2/GCP and just want instant live prices, leave Secrets blank — the dashboard automatically uses Live Yahoo Finance.)*
4. Click **Deploy!** Within ~30 seconds you get your permanent daily HTTPS URL:
   `https://<your-app-name>.streamlit.app`
