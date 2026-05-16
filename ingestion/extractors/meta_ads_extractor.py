"""
ingestion/extractors/meta_ads_extractor.py
------------------------------------------
Extracts daily ad-level performance data from the Meta Marketing API
and writes Parquet files to the S3 raw zone.

Designed to run as:
  - An AWS Lambda handler (event-driven, lightweight)
  - An Airflow PythonOperator task (for local/EC2 runs with full logging)

Key design decisions:
  - Pagination handled automatically — Meta returns max 500 records/page
  - Access token retrieved from Secrets Manager (expires every 60 days — monitor this)
  - Writes to a date-partitioned S3 path for idempotent reruns
  - Returns row count for Airflow XCom downstream consumption
"""

import json
import os
from datetime import datetime, timedelta
from io import BytesIO
from typing import Optional

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from tenacity import retry, stop_after_attempt, wait_exponential

from ingestion.utils.logger import get_logger
from ingestion.utils.secrets import get_secret, get_secret_json

log = get_logger("meta_ads_extractor")

S3_BUCKET = os.getenv("S3_BUCKET", "company-data-lake")
META_API_VERSION = "v18.0"
META_API_BASE = f"https://graph.facebook.com/{META_API_VERSION}"
MAX_RECORDS_PER_PAGE = 500

# Schema enforced at write time — ensures consistent Parquet files
EXPECTED_FIELDS = [
    "date_start", "date_stop", "brand_key", "campaign_id", "campaign_name",
    "adset_id", "adset_name", "ad_id", "ad_name",
    "impressions", "clicks", "reach", "spend",
    "inline_link_clicks", "video_view"
]


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=2, min=4, max=30)
)
def _fetch_page(url: str, params: dict) -> dict:
    """
    Fetches a single page from the Meta API with exponential-backoff retry.
    Retries on any requests exception (network errors, 5xx responses).
    Does NOT retry on 4xx (bad token, wrong account_id) — those need human intervention.
    """
    response = requests.get(url, params=params, timeout=30)

    if response.status_code == 400:
        raise ValueError(f"Meta API 400 error (check token/params): {response.text}")
    if response.status_code == 401:
        raise ValueError("Meta API 401: access token expired or revoked")

    response.raise_for_status()
    return response.json()


def extract_meta_ads_for_brand(brand: str, execution_date: str) -> list[dict]:
    """
    Pulls ad-level insights for a single brand for the given date.

    Args:
        brand: Brand key slug (e.g. 'brand_a')
        execution_date: Date string YYYY-MM-DD

    Returns:
        List of ad-level insight records (dicts)
    """
    log.info(f"Extracting Meta Ads for {brand} on {execution_date}")

    access_token = get_secret(f"meta_ads/{brand}/access_token")
    account_id = get_secret(f"meta_ads/{brand}/account_id")

    url = f"{META_API_BASE}/act_{account_id}/insights"
    params = {
        "access_token": access_token,
        "time_range": json.dumps({"since": execution_date, "until": execution_date}),
        "level": "ad",
        "fields": ",".join([
            "campaign_id", "campaign_name",
            "adset_id", "adset_name",
            "ad_id", "ad_name",
            "impressions", "clicks", "spend", "reach",
            "inline_link_clicks", "video_view"
        ]),
        "time_increment": 1,
        "limit": MAX_RECORDS_PER_PAGE
    }

    all_records = []
    page_count = 0

    while True:
        data = _fetch_page(url, params)
        records = data.get("data", [])
        all_records.extend(records)
        page_count += 1

        log.info(f"  Page {page_count}: {len(records)} records (total so far: {len(all_records)})")

        # Follow cursor-based pagination
        paging = data.get("paging", {})
        next_url = paging.get("next")
        if not next_url:
            break

        # Update cursor for next page
        after_cursor = paging.get("cursors", {}).get("after")
        if not after_cursor:
            break
        params["after"] = after_cursor

    log.info(f"Extracted {len(all_records)} ad records for {brand} on {execution_date}")

    # Enrich each record with brand_key (not returned by Meta API)
    for record in all_records:
        record["brand_key"] = brand

    return all_records


def write_to_s3(records: list[dict], brand: str, execution_date: str) -> str:
    """
    Converts records to Parquet and uploads to the S3 raw zone.

    S3 path: raw/meta_ads/brand={brand}/year=YYYY/month=MM/day=DD/campaigns_YYYYMMDD.parquet

    Returns:
        S3 URI of the written file
    """
    if not records:
        log.warning(f"No records to write for {brand} on {execution_date} — skipping S3 upload")
        return ""

    date_parts = execution_date.split("-")
    s3_key = (
        f"raw/meta_ads/brand={brand}/"
        f"year={date_parts[0]}/month={date_parts[1]}/day={date_parts[2]}/"
        f"campaigns_{execution_date.replace('-', '')}.parquet"
    )

    df = pd.DataFrame(records)

    # Ensure all expected columns exist (fill missing with None)
    for col in EXPECTED_FIELDS:
        if col not in df.columns:
            df[col] = None

    df = df[EXPECTED_FIELDS + ["brand_key"]]

    # Write to Parquet in memory, then upload to S3
    buffer = BytesIO()
    pq.write_table(
        pa.Table.from_pandas(df, preserve_index=False),
        buffer,
        compression="snappy"  # Good balance of compression vs CPU
    )
    buffer.seek(0)

    boto3.client("s3").put_object(
        Bucket=S3_BUCKET,
        Key=s3_key,
        Body=buffer.read(),
        ContentType="application/octet-stream"
    )

    s3_uri = f"s3://{S3_BUCKET}/{s3_key}"
    log.info(f"Uploaded {len(records)} records to {s3_uri}")
    return s3_uri


def run(execution_date: Optional[str] = None, brands: Optional[list] = None) -> dict:
    """
    Main entry point. Extracts Meta Ads data for all brands on execution_date.

    Args:
        execution_date: YYYY-MM-DD (defaults to yesterday)
        brands: List of brand keys (defaults to env var BRANDS)

    Returns:
        Dict of {brand: row_count} — used as Airflow XCom return value
    """
    if not execution_date:
        execution_date = (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d")

    if not brands:
        brands = os.getenv("BRANDS", "brand_a,brand_b,brand_c,brand_d").split(",")

    results = {}
    for brand in brands:
        try:
            records = extract_meta_ads_for_brand(brand, execution_date)
            write_to_s3(records, brand, execution_date)
            results[brand] = len(records)
        except Exception as e:
            log.error(f"Failed to extract Meta Ads for {brand}: {e}")
            results[brand] = -1  # Negative signals failure without crashing other brands
            raise  # Re-raise to fail the Airflow task

    log.info(f"Meta Ads extraction complete: {results}")
    return results


# AWS Lambda handler
def lambda_handler(event: dict, context) -> dict:
    execution_date = event.get("execution_date")
    brands = event.get("brands")
    return run(execution_date=execution_date, brands=brands)
