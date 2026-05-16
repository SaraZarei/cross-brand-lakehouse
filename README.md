# Cross-Brand Marketing & Content Lakehouse (AWS → BigQuery)

A production-grade ELT Lakehouse that unifies **GA4**, **Meta Ads**, **Google Ads**, and **CMS** data across four brands into a single governed analytical platform in BigQuery — orchestrated with Apache Airflow and transformed with dbt.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                        SOURCE SYSTEMS                           │
│  GA4 (BigQuery Export) │ Meta Ads API │ Google Ads API │ CMS RDS│
└────────────┬───────────┴──────┬───────┴──────┬─────────┴───┬───┘
             │                  │              │             │
             ▼                  ▼              ▼             ▼
┌─────────────────────────────────────────────────────────────────┐
│                    EXTRACTION LAYER (AWS)                        │
│         Python scripts │ AWS Lambda │ EventBridge Triggers       │
└──────────────────────────────┬──────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                    RAW ZONE (S3 → GCS)                          │
│   Partitioned Parquet/JSON by brand/year/month/day              │
└──────────────────────────────┬──────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                  BIGQUERY RAW TABLES                            │
│        Partitioned, schema-enforced, idempotent loads           │
└──────────────────────────────┬──────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                    DBT TRANSFORMATION LAYER                     │
│  Staging → Intermediate → Marts (Star Schema + 3NF)             │
│  Tests │ Macros │ Snapshots │ Documentation │ Source Freshness  │
└──────────────────────────────┬──────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                   SERVING LAYER                                 │
│              Power BI Dashboards │ Ad-hoc SQL                   │
└─────────────────────────────────────────────────────────────────┘
```

**Orchestration**: Apache Airflow (all layers coordinated via DAGs with sensors, retries, SLA monitoring, and Slack/email alerts)

---

## Project Structure

```
.
├── dbt_project/                  # All dbt transformation logic
│   ├── models/
│   │   ├── staging/              # One model per source, light cleaning only
│   │   │   ├── ga4/
│   │   │   ├── meta_ads/
│   │   │   ├── google_ads/
│   │   │   └── cms/
│   │   ├── intermediate/         # Business logic, joins, attribution
│   │   └── marts/                # Final analytical tables
│   │       ├── core/             # Fact + dimension tables (star schema)
│   │       ├── marketing/        # Campaign KPI marts
│   │       └── editorial/        # Content performance marts
│   ├── macros/                   # Reusable SQL macros
│   ├── tests/                    # Singular data quality tests
│   ├── snapshots/                # SCD Type 2 snapshots
│   ├── seeds/                    # Reference/lookup data
│   └── analyses/                 # Ad-hoc exploratory SQL
│
├── ingestion/                    # Python extraction & loading scripts
│   ├── extractors/               # One extractor per source
│   ├── loaders/                  # S3→GCS→BigQuery loaders
│   └── utils/                    # Shared helpers (secrets, alerts, logging)
│
├── airflow/                      # Airflow DAGs and plugins
│   └── dags/
│
├── config/                       # Environment configs (non-secret)
├── docs/                         # Architecture diagrams, data dictionary
└── .github/workflows/            # CI/CD pipelines
```

---

## Quick Start

### Prerequisites

- Python 3.10+
- dbt-bigquery
- Apache Airflow 2.7+
- AWS CLI configured
- GCP service account with BigQuery + GCS permissions

### Installation

```bash
# Clone the repo
git clone https://github.com/YOUR_USERNAME/cross-brand-lakehouse.git
cd cross-brand-lakehouse

# Install Python dependencies
pip install -r requirements.txt

# Set up dbt profile
cp dbt_project/profiles.yml.example ~/.dbt/profiles.yml
# Edit with your BigQuery project + dataset details

# Install dbt packages
cd dbt_project && dbt deps

# Test dbt connection
dbt debug
```

### Environment Variables

Copy `.env.example` to `.env` and fill in your credentials:

```bash
cp .env.example .env
```

Required variables:

| Variable | Description |
|---|---|
| `GCP_PROJECT_ID` | BigQuery project ID |
| `GCS_BUCKET` | GCS staging bucket name |
| `S3_BUCKET` | S3 raw zone bucket name |
| `AWS_REGION` | AWS region |
| `RDS_HOST` | CMS PostgreSQL RDS host |
| `RDS_DB` | CMS database name |
| `RDS_USER` | CMS database user |
| `SLACK_WEBHOOK_URL` | Slack webhook for pipeline alerts |
| `AIRFLOW_HOME` | Airflow home directory |

Secrets (Meta token, Google credentials, DB passwords) are stored in **AWS Secrets Manager** — see `config/secrets_schema.md`.

---

## dbt Layers

| Layer | Prefix | Materialization | Purpose |
|---|---|---|---|
| Staging | `stg_` | View | Raw source cleaning, renaming, casting |
| Intermediate | `int_` | Table | Business logic, joins, sessionization |
| Marts — Core | `fact_`, `dim_` | Incremental / Table | Star schema for KPI reporting |
| Marts — Marketing | `mart_` | Table | Campaign performance aggregations |
| Marts — Editorial | `mart_` | Table | Content analytics aggregations |

---

## Data Quality

- **112 dbt tests** covering `not_null`, `unique`, `accepted_values`, `relationships`, and custom singular tests
- **Source freshness checks** — pipeline fails if GA4 data is older than 36 hours
- **Anomaly detection** — flags >40% spend deviation or >50% session deviation vs. 7-day rolling average
- **Schema validation** at ingestion — row count thresholds, type checks, required field enforcement

---

## Key Design Decisions

| Decision | Rationale |
|---|---|
| ELT over ETL | Raw data preserved in BigQuery; transform logic can be changed and rerun without re-extraction |
| Parquet in S3/GCS | ~75% smaller than CSV; preserves types; faster BigQuery loads |
| Partition by date, cluster by brand+channel | Minimises bytes scanned on most common query patterns |
| Idempotent partition overwrites | Safe reruns — no duplicates on retry |
| 3-day incremental lookback | Covers Meta Ads late data revisions without full table rebuilds |
| Spine model for zeros | Guarantees complete date × brand × channel grid; no silent gaps in charts |

---

## Outcomes

| Metric | Result |
|---|---|
| Manual preparation time | ↓ ~70% |
| Analyst productivity | ↑ ~30% |
| Data freshness | Daily by 6:30 AM UTC |
| dbt models | 47 |
| dbt tests | 112 |
| Pipeline uptime | >99% (self-healing via Airflow catchup + idempotent loads) |

---

## License

MIT
