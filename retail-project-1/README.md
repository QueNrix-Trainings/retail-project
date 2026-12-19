# Retail Sales Analytics: Databricks Medallion Pipeline

An end-to-end data engineering project on Databricks. Messy retail order CSVs are ingested, cleaned and modelled through a **bronze → silver → gold** architecture, orchestrated by a scheduled job, and served through an **AI/BI dashboard** and a monitoring **alert**.

## Architecture

```
CSV files (Unity Catalog Volume)
        │
        ▼
 ┌─────────────┐     ┌─────────────┐     ┌─────────────┐     ┌──────────────┐
 │   BRONZE    │ ──▶ │   SILVER    │ ──▶ │    GOLD     │ ──▶ │  DASHBOARD   │
 │ raw ingest  │     │ clean + dedupe│    │ star schema │     │  + ALERT     │
 └─────────────┘     └─────────────┘     └─────────────┘     └──────────────┘
        └──────────── orchestrated by a Databricks Job ────────────┘
```

| Layer | Schema | Table(s) | Purpose |
|---|---|---|---|
| Bronze | `retail._bronze` | `retail_raw_data` | Raw data from every CSV in the Volume, plus `_source_file` and `_ingestion_time` audit columns |
| Silver | `retail._silver` | `retail_clean_data` | Standardized, typed and deduplicated data (one row per order) |
| Gold | `retail._gold` | `orders`, `customers`, `products`, `suppliers`, `payment_methods`, `payment_statuses` | BI-ready tables in a star schema |

## Tech stack

- Databricks (Free Edition, serverless compute)
- Unity Catalog (catalog, schemas, Volumes)
- PySpark and Spark SQL
- Databricks Jobs (orchestration)
- Databricks AI/BI Dashboards and SQL Alerts

## Data

Raw order data with 21 columns: order, customer, product, supplier and payment details.

The source data is intentionally messy, to mimic real-world feeds:

| Problem | Example |
|---|---|
| Mixed date formats | `2026-05-17`, `2026/11/27`, `23-08-2026`, `May 05, 2026` |
| Currency symbols in numbers | `₹999`, `Rs. 999`, `1,199` |
| Inconsistent casing and spacing | `KARTHIK RAO`, `Vikram  Joshi`, `Hyderabad ` |
| Inconsistent categories | `CC`, `COD`, `upi`, `netbanking`, `cancelled`, `DELIVERED` |
| Invalid emails and phone formats | `not_an_email`, `+91-96855-82861`, `91933 49856` |
| Nulls and invalid values | missing prices, totals, discounts; quantity of `0` and `-2` |
| Duplicate rows | exact duplicate orders across and within files |

The project was tested with three CSV batches (300 rows in total, 288 unique orders) covering 29 customers, 8 suppliers and 20 products across 8 categories.

## Pipeline details

### 1. Bronze: ingestion
- Reads **every CSV in the Volume folder** with `read_files(...)`, so new files are picked up automatically.
- Reads all columns as strings (`inferSchema => false`) to avoid load failures on dirty data.
- Adds `_source_file` and `_ingestion_time` for lineage.

### 2. Silver: cleaning
Implemented as a chain of temporary views, one fix per step:
- Standardize dates, prices and text fields (casing, whitespace, currency symbols)
- Type-cast columns safely with `try_cast`
- Recalculate missing totals from quantity, unit price and discount
- **Deduplicate** with `ROW_NUMBER() ... QUALIFY ... = 1`, keeping the latest row per `order_id`

### 3. Gold: modelling
Splits the cleaned data into fact and dimension tables for BI use: `orders` (fact) with `customers`, `products`, `suppliers`, `payment_methods` and `payment_statuses`.

### 4. Orchestration
A Databricks Job chains the layers, with each task depending on the previous one:

`bronze_load → silver_clean → gold_build → dashboard_refresh`

New data is processed by dropping a CSV into the Volume folder and running (or scheduling) the job.

## Dashboard

AI/BI dashboard built on the gold layer:

| Widget | Description |
|---|---|
| Total Revenue | Sum of `total_amount`, excluding cancelled orders |
| Total Customers | Distinct active customers |
| Total Suppliers | Distinct active suppliers |
| Monthly Revenue | Line chart of revenue by month, excluding cancelled orders |

Current results on the sample data: **about ₹1.08M revenue, 29 customers, 8 suppliers**.

<!-- Add a screenshot: ![Dashboard](images/dashboard.png) -->

## Alerts

SQL alert queries return a single number checked against a threshold, for example:
- Cancellation rate above 10%
- Revenue for the previous day below a target
- No new orders in the last 24 hours (pipeline health check)

## Key learnings

- **Validate numbers, don't just trust the dashboard.** Revenue initially showed 1.11M while the expected figure was about 1.08M. Comparing `COUNT(*)` with `COUNT(DISTINCT order_id)` in silver (300 vs 288) revealed 12 duplicate orders.
- **The bug was a missing `= 1` in a `QUALIFY` clause.** Without it, the row-number window filtered nothing.
- **Point ingestion at a folder, not a single file**, or new files are silently ignored.
- **Standardize before filtering.** Filters like `order_status != 'Cancelled'` miss `cancelled` and `CANCELLED` unless casing is normalized first.
- **Keep numeric columns numeric.** Format values (for example, 1.08M) in the dashboard, not in SQL strings.

## Repository structure

```
.
├── notebooks/
│   ├── 01_bronze_load.py
│   ├── 02_silver_clean.py
│   └── 03_gold_build.py
├── sql/
│   ├── dashboard_datasets.sql
│   └── alerts.sql
├── data/
│   └── sample_csvs/
├── images/
│   └── dashboard.png
└── README.md
```

## How to run

1. Create the catalog and schemas: `retail`, `_bronze`, `_silver`, `_gold`.
2. Create a Volume in `_bronze` and upload the CSV files.
3. Run the notebooks in order (bronze, silver, gold), or run the Databricks Job.
4. Open the dashboard and click **Refresh**.
5. To load new data, upload another CSV to the same Volume folder and re-run the job.

## Possible improvements

- Switch bronze to incremental ingestion with Auto Loader or `COPY INTO`
- Replace the full silver and gold rebuilds with incremental merges
- Add data quality expectations and quarantine tables for rejected rows
- Add dashboard widgets: revenue by category, supplier, city and top products, with a date filter
- Add a file-arrival trigger and failure notifications to the job

## Author

**Your Name**
[LinkedIn](https://www.linkedin.com/) · [GitHub](https://github.com/)