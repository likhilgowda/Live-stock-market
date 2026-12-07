# AWS QuickSight Dashboard Specification: Real-Time Stock Market Analytics

## 1. Overview & Architecture

This specification defines the Amazon QuickSight DataSet, Calculated Fields, Filters, and 6-visual executive dashboard backed by Amazon Athena (`stock_market_db.processed_stocks`).

- **Data Source**: Amazon Athena (Workgroup: `stock_market_workgroup`)
- **Database / Table**: `stock_market_db.processed_stocks`
- **Storage Format**: Apache Parquet partitioned by `(symbol, date)` on `s3://<processed-bucket>/processed/`
- **Query Mode**: Direct Query (real-time) or SPICE with 15-minute incremental refresh

---

## 2. Dataset Schema & Calculated Fields

### Physical Columns (from Glue Data Catalog)

| Column | Type | Description |
| :--- | :--- | :--- |
| `symbol` | `STRING` | Stock ticker (`AAPL`, `MSFT`, `GOOGL`, `AMZN`, `TSLA`, `NVDA`, `META`, `NFLX`) |
| `timestamp` | `DATETIME` | Event timestamp in UTC |
| `open` | `DECIMAL` | Interval opening price |
| `high` | `DECIMAL` | Interval high price |
| `low` | `DECIMAL` | Interval low price |
| `close` | `DECIMAL` | Interval/latest closing price |
| `volume` | `INTEGER` | Trading volume |
| `previous_close` | `DECIMAL` | Previous session close |
| `price_change` | `DECIMAL` | `close - previous_close` |
| `price_change_pct` | `DECIMAL` | `(close - previous_close) / previous_close * 100` |
| `moving_avg_5min` | `DECIMAL` | 5-minute rolling average close |
| `moving_avg_1hour` | `DECIMAL` | 1-hour rolling average close |
| `volatility` | `DECIMAL` | `high - low` |
| `is_spike` | `INTEGER` / `BOOLEAN` | `true` when `abs(price_change_pct) > 2` |
| `date` | `STRING` / `DATE` | Partition date (`YYYY-MM-DD`) |

### Calculated Fields

1. **`hour_of_day`** (Integer / Dimension)
   ```text
   extract('HH', {timestamp})
   ```
2. **`latest_close_flag`** (Integer / Filter Helper)
   ```text
   ifelse({timestamp} = maxOver({timestamp}, [{symbol}], PRE_AGG), 1, 0)
   ```
3. **`direction_label`** (String / Conditional Color)
   ```text
   ifelse({price_change_pct} > 0, 'Gainer', ifelse({price_change_pct} < 0, 'Loser', 'Flat'))
   ```
4. **`volatility_pct`** (Decimal / Normalized Volatility)
   ```text
   ifelse({close} > 0, ({volatility} / {close}) * 100, 0)
   ```
5. **`ma_crossover_signal`** (String / Momentum Signal)
   ```text
   ifelse({close} > {moving_avg_1hour}, 'Above 1H MA', 'Below 1H MA')
   ```

---

## 3. Global Dashboard Filters (Controls)

| Filter Control | Field | Type | Default | Scope |
| :--- | :--- | :--- | :--- | :--- |
| **Symbol Filter** | `symbol` | Multi-select dropdown | All 8 symbols | Applied to Visuals 2, 3, 4, 5, 6 (single-symbol selector optional on Visual 2) |
| **Date Filter** | `date` | Date picker / dropdown | Latest trading date | Applied to all visuals |
| **Hour Filter** | `hour_of_day` | Slider / multi-select (`0`–`23`) | All hours (`0`–`23`) | Applied to Visuals 2, 4, 5, 6 |

---

## 4. Visual Specifications (6 Visuals)

### Visual 1: Live Price by Symbol (KPI Cards)
- **Visual Type**: KPI (Small Multiples or 8 KPI tiles per symbol)
- **Value**: `close` (Latest by `timestamp` using `latest_close_flag = 1`, or `avg` aggregated at latest timestamp)
- **Comparison / Target**: `previous_close`
- **Trend / Secondary**: `price_change_pct` formatted as `+0.00%` / `-0.00%`
- **Conditional Formatting**: Green when `price_change_pct >= 0`, Red when `price_change_pct < 0`

### Visual 2: Price Trend Over Time (Line Chart)
- **Visual Type**: Line Chart
- **X-Axis**: `timestamp` (Minute granularity)
- **Y-Axis**: `close`, `moving_avg_5min`, `moving_avg_1hour` (Average)
- **Color / Series**: Metric series or `symbol`
- **Dedicated Filter**: Single-select or multi-select `symbol` control (`AAPL` default)

### Visual 3: Top Gainers vs Losers (Bar Chart)
- **Visual Type**: Horizontal Bar Chart
- **Y-Axis**: `symbol` (sorted descending by `price_change_pct`)
- **Value**: `price_change_pct` (Latest snapshot `latest_close_flag = 1`)
- **Color**: `direction_label` (`Gainer` = `#16A34A`, `Loser` = `#DC2626`, `Flat` = `#64748B`)

### Visual 4: Volume by Symbol (Bar Chart)
- **Visual Type**: Vertical Bar Chart
- **X-Axis**: `symbol`
- **Value**: `SUM(volume)`
- **Sort**: Descending by `SUM(volume)`
- **Data Labels**: Enabled (abbreviated `M` / `K`)

### Visual 5: Volatility Heatmap
- **Visual Type**: Heat Map
- **Rows**: `symbol`
- **Columns**: `hour_of_day`
- **Color Value**: `MAX(volatility)` (or `AVG(volatility)`)
- **Color Scale**: Sequential gradient (`#FEF9C3` -> `#F59E0B` -> `#B91C1C`)

### Visual 6: Price Change Percent Table
- **Visual Type**: Table (Pivot / Flat Table)
- **Columns**: `symbol`, `timestamp`, `open`, `high`, `low`, `close`, `previous_close`, `price_change`, `price_change_pct`, `volatility`, `is_spike`, `ma_crossover_signal`
- **Sort**: `price_change_pct` descending
- **Conditional Formatting**: Highlight row badge where `is_spike = 1`; color `price_change_pct` green/red

---

## 5. Step-by-Step QuickSight Import Instructions

### Option A: QuickSight Console (Recommended First Setup)
1. **Verify Prerequisites**:
   - Ensure `terraform apply` has created the Glue database `stock_market_db` and Athena workgroup `stock_market_workgroup`.
   - Ensure the Glue Crawler (`stock-market-crawler`) has run at least once so `processed_stocks` appears in the Glue Data Catalog.
2. **Grant QuickSight Permissions to S3 & Athena**:
   - In AWS QuickSight, go to **Manage QuickSight -> Security & permissions -> Manage**.
   - Enable **Amazon Athena** and grant S3 read access to your `processed` bucket and read/write access to your `athena-results` bucket.
3. **Create Athena Data Source**:
   - Navigate to **Datasets -> New dataset -> Athena**.
   - Data source name: `stock_market_athena`.
   - Athena workgroup: `stock_market_workgroup`.
   - Click **Validate connection**, then **Create data source**.
4. **Select Table & Mode**:
   - Choose catalog `AwsDataCatalog`, database `stock_market_db`, table `processed_stocks`.
   - Choose **Directly query your data** (for lowest latency) or **SPICE** (for fast dashboard rendering on 15-min refresh).
5. **Add Calculated Fields & Filters**:
   - Click **Edit/Preview data -> Add calculated field** and paste the 5 formulas in Section 2 (`hour_of_day`, `latest_close_flag`, `direction_label`, `volatility_pct`, `ma_crossover_signal`).
   - Save & publish the dataset.
6. **Build Analysis & Visuals**:
   - Create an Analysis from the dataset, add the 3 global filter controls (`symbol`, `date`, `hour_of_day`), and configure the 6 visuals per Section 4.
   - Click **Share -> Publish dashboard**.

### Option B: Programmatic Template Import via AWS CLI
1. Replace `<ACCOUNT_ID>`, `<REGION>`, and `<ATHENA_DATA_SOURCE_ARN>` placeholders in `dashboard_spec.json`.
2. Create the QuickSight DataSet:
   ```bash
   aws quicksight create-data-set \
     --aws-account-id <ACCOUNT_ID> \
     --cli-input-json file://dashboards/quicksight/dataset_cli.json
   ```
3. Use `dashboards/quicksight/dashboard_spec.json` as the reference `Definition` block for `aws quicksight create-analysis` or `aws quicksight create-dashboard` once the dataset ARN is bound.
