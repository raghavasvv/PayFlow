# US Payroll Data Engineering — ETL Project

> **An end-to-end Extract, Transform and Load (ETL) pipeline for US Payroll data  
> using Amazon S3, Snowpipe, Snowflake, Apache Airflow, and Power BI.**

---

## Architecture

```
┌─────────────────┐     ┌──────────────┐     ┌─────────────┐     ┌──────────────────┐     ┌──────────────────┐
│  Data Source     │────▶│  Amazon S3   │────▶│  Snowpipe   │────▶│    Snowflake     │────▶│    Power BI      │
│  (US Payroll     │     │  Raw Layer   │     │  (Trigger)  │     │  Transform &     │     │  Data Viz &      │
│   1,000 rows)    │     │  S3 Bucket   │     │  Auto-Ingest│     │  Load to DWH     │     │  Dashboards      │
└─────────────────┘     └──────────────┘     └─────────────┘     └──────────────────┘     └──────────────────┘
         ▲
         │
┌─────────────────┐
│  Apache Airflow  │  ◀─── Orchestrates every step on a biweekly schedule
│  (Orchestration) │
└─────────────────┘
```

---

##  Project Structure

```
us_payroll_etl_project/
│
├── data/
│   └── us_payroll_data.csv          # 1,000 rows of US payroll data
│
├── scripts/
│   ├── 1_extract_to_s3.py           # Extract: Validates & uploads CSV to S3
│   └── 2_snowpipe_trigger.py        # Trigger: Configures & triggers Snowpipe
│
├── sql/
│   └── 3_transform_load.sql         # Transform & Load: Full Snowflake SQL
│
├── airflow/
│   └── payroll_etl_dag.py           # Airflow DAG: Orchestrates all steps
│
├── powerbi/
│   └── powerbi_setup.txt            # Power BI connection + DAX measures guide
│
├── .env.template                    # Environment variables template
└── README.md                        # This file
```

---

## 📊 Dataset — US Payroll Data
---

## 🚀 How to Run the Project

### Prerequisites

```bash
pip install boto3 pandas python-dotenv snowflake-connector-python apache-airflow
pip install apache-airflow-providers-amazon apache-airflow-providers-snowflake
```

### 1. Configure Environment

```bash
cp .env.template .env
# Edit .env with your AWS and Snowflake credentials
```

### 2. Extract — Upload to S3

```bash
python scripts/1_extract_to_s3.py
```

This will:
- Load and validate `us_payroll_data.csv`
- Upload it to `s3://us-payroll-etl-bucket/raw/payroll/YYYY/MM/DD/`

### 3. Set Up Snowpipe (One-Time Setup)

In Snowflake worksheet, run the SETUP_SQL block printed by:
```bash
python scripts/2_snowpipe_trigger.py
```

Then:
- Copy the `notification_channel` SQS ARN from `SHOW PIPES`
- Add it to your S3 bucket → Properties → Event Notifications

### 4. Transform & Load — Snowflake SQL

In Snowflake, open and run:
```
sql/3_transform_load.sql
```

This creates:
- `PAYROLL_DB.RAW.PAYROLL_RAW` — raw ingested data
- `PAYROLL_DB.STAGING.PAYROLL_CLEANED` — standardized & enriched
- `PAYROLL_DB.ANALYTICS.FACT_PAYROLL` — fact table
- `PAYROLL_DB.ANALYTICS.DIM_EMPLOYEE` — employee dimension
- `PAYROLL_DB.ANALYTICS.DIM_DATE` — date dimension
- 5 reporting views for Power BI

### 5. Connect Power BI

Follow `powerbi/powerbi_setup.txt` to:
- Connect Power BI Desktop to Snowflake
- Set data model relationships
- Add DAX measures
- Build the 5-page dashboard

---

## ⚙️ Airflow Orchestration

See the full Airflow guide below, or check `airflow/payroll_etl_dag.py`.

**DAG:** `us_payroll_etl_pipeline`  
**Schedule:** Every 2 weeks (1st and 15th of each month at 6 AM)

DAG Task Flow:
```
validate_source → upload_to_s3 → trigger_snowpipe → row_count_check
                                                           │
                                          ┌────────────────┴────────────────┐
                                          ▼                                 ▼
                                 alert_mismatch                   run_transformations
                                          │                                 │
                                          └──────────┬──────────────────────┘
                                                     ▼
                                               validate_transform
                                                     │
                                               notify_success
                                                     │
                                                    end
```

---

## 📈 Power BI Dashboards

| Page | Content |
|------|---------|
| Executive Summary | KPIs, total payroll, headcount, payroll trend |
| Department Breakdown | Gross pay, avg salary, headcount by dept |
| Geographic View | Map of payroll by US state |
| Compensation & Equity | Gender pay gap, salary bands, ethnicity mix |
| Employee Detail | Top earners table with slicers |

---

## 🛠 Tech Stack

| Tool | Purpose |
|------|---------|
| **Python** | Data generation, extraction, S3 upload |
| **Amazon S3** | Raw data lake / staging area |
| **Snowpipe** | Automated, event-driven data ingestion |
| **Snowflake** | Cloud data warehouse (transform & load) |
| **Apache Airflow** | Pipeline orchestration & scheduling |
| **Power BI** | Business intelligence & visualization |

---

## 👤 Author

Built as a data engineering portfolio project demonstrating  
a full production-grade ETL pipeline on cloud infrastructure.
