"""
ingestion/extractors/cms_extractor.py
--------------------------------------
Extracts CMS data from the AWS RDS PostgreSQL read replica and uploads
Parquet files to the S3 raw zone.

Tables extracted:
  - articles      → incremental by updated_at
  - authors       → full snapshot (small, rarely changes)
  - categories    → full snapshot (small, rarely changes)
  - article_views → incremental by view_date

Key design decisions:
  - Uses psycopg2 with a connection pool via SQLAlchemy for reliability
  - Incremental extraction uses updated_at / view_date — no CDC needed at our volume
  - Parquet output preserves types (dates, integers) unlike CSV
  - Row count returned as XCom for downstream monitoring
"""

import os
from datetime import datetime, timedelta
from io import BytesIO
from typing import Optional

import boto3
import pandas as pd
import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import create_engine, text

from ingestion.utils.logger import get_logger
from ingestion.utils.secrets import get_secret_json

log = get_logger("cms_extractor")

S3_BUCKET = os.getenv("S3_BUCKET", "company-data-lake")


def get_rds_engine():
    """
    Creates a SQLAlchemy engine connected to the CMS RDS read replica.
    Credentials sourced from Secrets Manager.
    """
    creds = get_secret_json("cms/rds/credentials")
    host = os.getenv("RDS_HOST", creds["host"])
    port = os.getenv("RDS_PORT", creds.get("port", 5432))
    db = os.getenv("RDS_DB", creds["database"])
    user = creds["username"]
    password = creds["password"]

    connection_string = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}"
    engine = create_engine(
        connection_string,
        pool_size=2,
        max_overflow=0,
        pool_pre_ping=True,  # Validates connection before use
        connect_args={"connect_timeout": 10}
    )
    log.info(f"RDS engine created for {host}:{port}/{db}")
    return engine


def extract_articles(engine, execution_date: str) -> pd.DataFrame:
    """
    Incremental extraction: articles updated on execution_date.
    Uses updated_at for change detection — covers new articles and edits.
    """
    query = text("""
        SELECT
            article_id,
            brand_id,
            title,
            author_id,
            category_id,
            status,
            url_slug,
            word_count,
            published_at,
            updated_at,
            created_at
        FROM articles
        WHERE updated_at::date = :exec_date
        ORDER BY article_id
    """)

    with engine.connect() as conn:
        df = pd.read_sql(query, conn, params={"exec_date": execution_date})

    log.info(f"Extracted {len(df)} articles updated on {execution_date}")
    return df


def extract_authors(engine) -> pd.DataFrame:
    """Full snapshot of authors table (small reference table, <500 rows)."""
    query = text("""
        SELECT author_id, brand_id, display_name, email, bio, created_at
        FROM authors
        WHERE is_active = TRUE
        ORDER BY author_id
    """)
    with engine.connect() as conn:
        df = pd.read_sql(query, conn)
    log.info(f"Extracted {len(df)} authors (full snapshot)")
    return df


def extract_categories(engine) -> pd.DataFrame:
    """Full snapshot of categories table (small reference table, <100 rows)."""
    query = text("""
        SELECT category_id, brand_id, category_name, slug, parent_category_id
        FROM categories
        ORDER BY category_id
    """)
    with engine.connect() as conn:
        df = pd.read_sql(query, conn)
    log.info(f"Extracted {len(df)} categories (full snapshot)")
    return df


def extract_article_views(engine, execution_date: str) -> pd.DataFrame:
    """
    Incremental extraction: article views for execution_date.
    article_views is aggregated daily by the CMS — one row per article per day.
    """
    query = text("""
        SELECT
            view_id,
            article_id,
            brand_id,
            view_date,
            page_views,
            unique_visitors,
            avg_time_on_page_seconds,
            bounce_rate
        FROM article_views
        WHERE view_date = :exec_date
        ORDER BY article_id
    """)

    with engine.connect() as conn:
        df = pd.read_sql(query, conn, params={"exec_date": execution_date})

    log.info(f"Extracted {len(df)} article view records for {execution_date}")
    return df


def upload_to_s3(df: pd.DataFrame, table_name: str, execution_date: str) -> str:
    """
    Serialises a DataFrame to Parquet and uploads to S3 raw zone.

    Path pattern:
      raw/cms/{table_name}/year=YYYY/month=MM/day=DD/{table_name}_YYYYMMDD.parquet
    """
    if df.empty:
        log.warning(f"Empty DataFrame for {table_name} on {execution_date} — skipping upload")
        return ""

    date_parts = execution_date.split("-")
    s3_key = (
        f"raw/cms/{table_name}/"
        f"year={date_parts[0]}/month={date_parts[1]}/day={date_parts[2]}/"
        f"{table_name}_{execution_date.replace('-', '')}.parquet"
    )

    buffer = BytesIO()
    pq.write_table(
        pa.Table.from_pandas(df, preserve_index=False),
        buffer,
        compression="snappy"
    )
    buffer.seek(0)

    boto3.client("s3").put_object(
        Bucket=S3_BUCKET,
        Key=s3_key,
        Body=buffer.read()
    )

    s3_uri = f"s3://{S3_BUCKET}/{s3_key}"
    log.info(f"Uploaded {table_name} ({len(df)} rows) to {s3_uri}")
    return s3_uri


def run(execution_date: Optional[str] = None) -> dict:
    """
    Main entry point — extracts all CMS tables and uploads to S3.

    Returns:
        Row counts per table for Airflow XCom
    """
    if not execution_date:
        execution_date = (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d")

    engine = get_rds_engine()
    results = {}

    try:
        # Incremental tables
        articles_df = extract_articles(engine, execution_date)
        upload_to_s3(articles_df, "articles", execution_date)
        results["articles"] = len(articles_df)

        article_views_df = extract_article_views(engine, execution_date)
        upload_to_s3(article_views_df, "article_views", execution_date)
        results["article_views"] = len(article_views_df)

        # Reference tables — always overwrite
        authors_df = extract_authors(engine)
        upload_to_s3(authors_df, "authors", execution_date)
        results["authors"] = len(authors_df)

        categories_df = extract_categories(engine)
        upload_to_s3(categories_df, "categories", execution_date)
        results["categories"] = len(categories_df)

    finally:
        engine.dispose()

    log.info(f"CMS extraction complete: {results}")
    return results
