"""
STEP 2 - SNOWPIPE TRIGGER
==========================
Configures and triggers Snowpipe to automatically ingest
raw CSV data from S3 into a Snowflake staging table.

Snowpipe listens to an S3 SQS event notification.
This script also manually triggers ingestion for testing.

Requirements:
    pip install snowflake-connector-python python-dotenv boto3
"""

import snowflake.connector
import boto3
import os
import json
import logging
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# ── CONFIG ────────────────────────────────────────────────────────────────────
SNOWFLAKE_ACCOUNT   = os.getenv("SNOWFLAKE_ACCOUNT")       # e.g. xy12345.us-east-1
SNOWFLAKE_USER      = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_PASSWORD  = os.getenv("SNOWFLAKE_PASSWORD")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "PAYROLL_WH")
SNOWFLAKE_DATABASE  = os.getenv("SNOWFLAKE_DATABASE", "PAYROLL_DB")
SNOWFLAKE_SCHEMA    = os.getenv("SNOWFLAKE_SCHEMA", "RAW")
SNOWFLAKE_ROLE      = os.getenv("SNOWFLAKE_ROLE", "SYSADMIN")

S3_BUCKET_NAME      = os.getenv("S3_BUCKET_NAME", "us-payroll-etl-bucket")
S3_RAW_PREFIX       = "raw/payroll/"
PIPE_NAME           = "PAYROLL_DB.RAW.PAYROLL_PIPE"
# ─────────────────────────────────────────────────────────────────────────────


SETUP_SQL = """
-- ============================================================
-- SNOWFLAKE SETUP: Run once to configure Snowpipe
-- ============================================================

-- 1. Create database & schema
CREATE DATABASE IF NOT EXISTS PAYROLL_DB;
CREATE SCHEMA IF NOT EXISTS PAYROLL_DB.RAW;
CREATE SCHEMA IF NOT EXISTS PAYROLL_DB.STAGING;
CREATE SCHEMA IF NOT EXISTS PAYROLL_DB.ANALYTICS;

-- 2. Create warehouse
CREATE WAREHOUSE IF NOT EXISTS PAYROLL_WH
    WITH WAREHOUSE_SIZE = 'X-SMALL'
    AUTO_SUSPEND = 120
    AUTO_RESUME = TRUE;

-- 3. Create S3 integration (run as ACCOUNTADMIN)
CREATE STORAGE INTEGRATION IF NOT EXISTS S3_PAYROLL_INTEGRATION
    TYPE = EXTERNAL_STAGE
    STORAGE_PROVIDER = 'S3'
    ENABLED = TRUE
    STORAGE_AWS_ROLE_ARN = '<YOUR_IAM_ROLE_ARN>'
    STORAGE_ALLOWED_LOCATIONS = ('s3://us-payroll-etl-bucket/raw/payroll/');

-- After running above, get the AWS external ID:
-- DESC INTEGRATION S3_PAYROLL_INTEGRATION;
-- Then add it to your IAM trust policy.

-- 4. Create external stage
CREATE STAGE IF NOT EXISTS PAYROLL_DB.RAW.S3_PAYROLL_STAGE
    URL = 's3://us-payroll-etl-bucket/raw/payroll/'
    STORAGE_INTEGRATION = S3_PAYROLL_INTEGRATION
    FILE_FORMAT = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1);

-- 5. Create raw staging table
CREATE TABLE IF NOT EXISTS PAYROLL_DB.RAW.PAYROLL_RAW (
    employee_id             NUMBER,
    first_name              VARCHAR(100),
    last_name               VARCHAR(100),
    gender                  VARCHAR(20),
    ethnicity               VARCHAR(50),
    state                   VARCHAR(5),
    department              VARCHAR(100),
    job_title               VARCHAR(150),
    employment_type         VARCHAR(20),
    employment_status       VARCHAR(20),
    hire_date               DATE,
    pay_period_start        DATE,
    pay_period_end          DATE,
    annual_salary           FLOAT,
    hourly_rate             FLOAT,
    hours_worked            NUMBER,
    gross_pay               FLOAT,
    federal_tax             FLOAT,
    state_tax               FLOAT,
    social_security         FLOAT,
    medicare                FLOAT,
    health_insurance_deduction FLOAT,
    retirement_401k         FLOAT,
    total_deductions        FLOAT,
    net_pay                 FLOAT,
    ytd_gross_pay           FLOAT,
    _ingested_at            TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

-- 6. Create Snowpipe
CREATE PIPE IF NOT EXISTS PAYROLL_DB.RAW.PAYROLL_PIPE
    AUTO_INGEST = TRUE
AS
COPY INTO PAYROLL_DB.RAW.PAYROLL_RAW (
    employee_id, first_name, last_name, gender, ethnicity, state,
    department, job_title, employment_type, employment_status,
    hire_date, pay_period_start, pay_period_end, annual_salary,
    hourly_rate, hours_worked, gross_pay, federal_tax, state_tax,
    social_security, medicare, health_insurance_deduction,
    retirement_401k, total_deductions, net_pay, ytd_gross_pay
)
FROM @PAYROLL_DB.RAW.S3_PAYROLL_STAGE
FILE_FORMAT = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1)
ON_ERROR = 'CONTINUE';

-- 7. Get SQS ARN to set up S3 event notification
SHOW PIPES LIKE 'PAYROLL_PIPE';
-- Copy notification_channel value → paste into S3 bucket Event Notifications
"""


def get_snowflake_conn():
    return snowflake.connector.connect(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DATABASE,
        schema=SNOWFLAKE_SCHEMA,
        role=SNOWFLAKE_ROLE,
    )


def trigger_snowpipe_manually(s3_file_path: str):
    """
    Manually trigger Snowpipe ingestion for a specific S3 file.
    Useful for backfills or testing without SQS auto-ingest.
    """
    logger.info("=" * 60)
    logger.info("  US PAYROLL ETL — SNOWPIPE TRIGGER")
    logger.info("=" * 60)

    conn = get_snowflake_conn()
    cur = conn.cursor()

    try:
        # Manually trigger the pipe for a specific file
        trigger_sql = f"""
            ALTER PIPE {PIPE_NAME} REFRESH 
            PREFIX='{s3_file_path}';
        """
        logger.info(f"Triggering pipe: {PIPE_NAME}")
        cur.execute(trigger_sql)
        logger.info("✅ Snowpipe refresh triggered successfully.")

        # Check pipe status
        cur.execute(f"SELECT SYSTEM$PIPE_STATUS('{PIPE_NAME}')")
        status = cur.fetchone()[0]
        status_json = json.loads(status)
        logger.info(f"Pipe status: {status_json.get('executionState', 'UNKNOWN')}")
        logger.info(f"Pending file count: {status_json.get('pendingFileCount', 0)}")

    finally:
        cur.close()
        conn.close()


def check_ingestion_history():
    """Check recent Snowpipe ingestion history."""
    conn = get_snowflake_conn()
    cur = conn.cursor()
    try:
        cur.execute("""
            SELECT pipe_name, file_name, row_count, status, first_error_message,
                   last_load_time
            FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
                TABLE_NAME => 'PAYROLL_RAW',
                START_TIME => DATEADD('hour', -24, CURRENT_TIMESTAMP())
            ))
            ORDER BY last_load_time DESC
            LIMIT 20
        """)
        rows = cur.fetchall()
        logger.info(f"Recent ingestion history ({len(rows)} records):")
        for r in rows:
            logger.info(f"  File: {r[1]} | Rows: {r[2]} | Status: {r[3]}")
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    print(SETUP_SQL)  # Print setup SQL to run in Snowflake UI
    # trigger_snowpipe_manually("raw/payroll/2024/01/15/payroll_20240115_120000.csv")
    # check_ingestion_history()
