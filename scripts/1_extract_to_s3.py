"""
STEP 1 - EXTRACT
=================
Uploads US Payroll CSV data to Amazon S3.
This simulates pulling data from a US Government / HR system
and staging it in S3 as the raw data lake layer.

Requirements:
    pip install boto3 pandas python-dotenv
"""

import boto3
import pandas as pd
import os
import logging
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# ── CONFIG ────────────────────────────────────────────────────────────────────
AWS_ACCESS_KEY     = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_KEY     = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_REGION         = os.getenv("AWS_REGION")
S3_BUCKET_NAME     = os.getenv("S3_BUCKET_NAME", "s3bucketpayroll")
S3_RAW_PREFIX      = "raw/payroll/"
LOCAL_CSV_PATH     = "../data/us_payroll_data.csv"
# ─────────────────────────────────────────────────────────────────────────────


def validate_data(df: pd.DataFrame) -> bool:
    """Basic data quality checks before upload."""
    logger.info("Running data validation...")
    required_cols = [
        "employee_id", "first_name", "last_name", "department",
        "gross_pay", "net_pay", "pay_period_start", "pay_period_end"
    ]
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        logger.error(f"Missing required columns: {missing}")
        return False

    if df["employee_id"].duplicated().any():
        logger.warning("Duplicate employee_ids found — check source data.")

    if (df["net_pay"] < 0).any():
        logger.error("Negative net_pay values detected — aborting upload.")
        return False

    logger.info(f"✅ Validation passed — {len(df)} rows, {len(df.columns)} columns.")
    return True


def upload_to_s3(local_path: str, bucket: str, s3_key: str) -> str:
    """Upload a local file to S3 and return the S3 URI."""
    s3_client = boto3.client(
        "s3",
        aws_access_key_id=AWS_ACCESS_KEY,
        aws_secret_access_key=AWS_SECRET_KEY,
        region_name=AWS_REGION,
    )

    logger.info(f"Uploading {local_path} → s3://{bucket}/{s3_key}")
    s3_client.upload_file(
        local_path,
        bucket,
        s3_key,
        ExtraArgs={"ContentType": "text/csv"},
    )
    s3_uri = f"s3://{bucket}/{s3_key}"
    logger.info(f"✅ Upload complete: {s3_uri}")
    return s3_uri


def extract():
    """Main extract function."""
    logger.info("=" * 60)
    logger.info("  US PAYROLL ETL — EXTRACT PHASE")
    logger.info("=" * 60)

    # Load CSV
    df = pd.read_csv(LOCAL_CSV_PATH)
    logger.info(f"Loaded {len(df)} rows from {LOCAL_CSV_PATH}")

    # Validate
    if not validate_data(df):
        raise ValueError("Data validation failed. Aborting extract.")

    # Build timestamped S3 key for partitioning
    run_ts = datetime.utcnow().strftime("%Y/%m/%d")
    file_name = f"payroll_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.csv"
    s3_key = f"{S3_RAW_PREFIX}{run_ts}/{file_name}"

    # Upload
    s3_uri = upload_to_s3(LOCAL_CSV_PATH, S3_BUCKET_NAME, s3_key)

    logger.info(f"Extract complete. File staged at: {s3_uri}")
    return s3_uri


if __name__ == "__main__":
    extract()
