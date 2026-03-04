# PySpark Retail Sales & Inventory Portfolio Project 🛒

A portfolio-ready, end-to-end Data Engineering pipeline showcasing PySpark, Lakehouse architecture (Bronze/Silver/Gold), and data modeling for a Retail Analytics use case.

## 🎯 Goal
> "I built an end-to-end Spark pipeline that ingests retail sales and product data from the web, models it into analytics tables, and serves a dashboard for revenue, margin, and inventory risk insights."

## 🏗 Architecture

![Architecture](https://img.shields.io/badge/Architecture-Data%20Pipeline-blue)

```text
[Synthetic Web Data]
        │
        ▼ (Python/Pandas)
[Bronze Layer] : Raw JSON/Parquet
        │
        ▼ (PySpark - Deduplication, Null Handling, Type Casting)
[Silver Layer] : Cleaned, Partitioned by event_date
        │
        ▼ (PySpark - Star Schema, Window Functions, Broadcast Joins)
[Gold Layer]   : dim_product, dim_store, fact_sales, mart_kpis
        │
        ▼ (PySpark/Pandas to Postgres)
[PostgreSQL]   : Serving Layer
        │
        ▼ 
[Streamlit]    : Real-Time BI Dashboard
```

## 🛠 Tech Stack
- **Data Processing:** PySpark (Spark SQL & DataFrame API)
- **Programming:** Python 3.10
- **Orchestration:** Prefect
- **Data Warehouse:** PostgreSQL (Dockerized)
- **Data Visualization:** Streamlit, Plotly Express
- **Testing & Quality:** Pytest, Ruff, Black, GitHub Actions

## 📊 Business KPIs Computed
- **Gross Revenue & Net Revenue** (after simulated discounts)
- **Gross Margin & Margin %**
- **Average Order Value (AOV)**
- **Units Sold**
- **Top Products Rank** (partitioned by category)
- **Rolling 7-Day Revenue**

## 🌟 PySpark Features Showcased
- **Partitioned Writes:** Silver transactional data is partitioned natively by `event_date`.
- **Incremental Processing:** Simulated by writing dynamic partitions (`partitionOverwriteMode="dynamic"`).
- **Broadcast Joins:** Used when joining the massive `fact_sales` table with the tiny `dim_product` table.
- **Window Functions:** Used for calculating the 7-day rolling revenue and ranking products by category.
- **Data Quality & Quarantine:** Malformed records (null products, negative quantities) are filtered out into a `data/lake/quarantine` directory.
- **Execution Plans:** The pipeline prints the logical/physical execution plan using `explain()` during the Gold build phase.

## 🚀 Setup Instructions

### 1. Prerequisites
- `Java 11+` (Required for PySpark)
- `Python 3.10+`
- `Docker Desktop` & `Make`

### 2. Environment Setup
```bash
git clone <your-repo>
cd pyspark-retail-portfolio
make setup
```

### 3. Start Database
```bash
make up
```

### 4. Run the Pipeline (Prefect Orchestration)
Executes Bronze, Silver, Gold, and Postgres loading in sequence.
```bash
make run
```

### 5. Launch the Dashboard
```bash
make dashboard
```

## 🧪 Testing and CI/CD
Tests are written using `pytest` to validate PySpark DataFrame logic. A GitHub Actions workflow (`ci.yml`) is provided out-of-the-box to run Black formatting, Ruff linting, and tests upon pull requests.
Run tests locally via:
```bash
make test
```

---

### 🎙️ Interview Talk Track (6-8 bullets)

1. **The Goal:** "I built an end-to-end PySpark Lakehouse pipeline to process retail sales data, model it into a Star Schema, and serve business-critical KPIs on a dashboard."
2. **Ingestion (Bronze):** "Raw transactional and product data is generated and landed into the Bronze layer as raw Parquet files."
3. **Data Quality (Silver):** "I used PySpark to clean the data. I built rules to drop duplicates and filter out bad records (like negative quantities) into a quarantine folder, while valid data was written to the Silver layer partitioned by event date."
4. **Data Modeling (Gold):** "Using PySpark, I joined the transactional data with dimension tables using `Broadcast joins` to optimize shuffling. I built a central `fact_sales` table and two aggregated Marts."
5. **Advanced Spark:** "To compute rolling 7-day revenue and rank top products within their specific categories, I utilized Spark Window Functions."
6. **Serving & Dashboarding:** "The Gold tables are pushed into a Dockerized PostgreSQL instance, which serves as the backend for a Streamlit app displaying margin, AOV, and top products."
7. **Orchestration:** "The entire DAG—from Bronze extraction to Postgres loading—is orchestrated using Prefect to ensure robust error handling and task dependency management."
8. **Testing & CI/CD:** "I implemented unit tests for the Spark logic using `pytest` and automated the linting/testing process via GitHub Actions."
