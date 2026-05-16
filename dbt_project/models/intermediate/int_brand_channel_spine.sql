{{
    config(
        materialized='table',
        tags=['intermediate', 'spine']
    )
}}

/*
  int_brand_channel_spine
  -----------------------
  Generates a complete cross-join of dates × brands × channels.
  This is the backbone of fact_daily_kpis.

  Why this model is critical:
  Without a spine, LEFT JOINs on sparse data produce gaps — days where a brand
  had zero paid spend simply won't appear in the output. Analysts see chart gaps
  and can't distinguish "no data" from "zero activity". The spine guarantees
  every combination has a row, and COALESCE in the fact model fills zeros.

  Date range: from project start date to today (inclusive).
  Channels: driven by the utm_source_mapping seed.
*/

WITH date_spine AS (
    {{
        dbt_utils.date_spine(
            datepart="day",
            start_date="cast('2023-01-01' as date)",
            end_date="current_date()"
        )
    }}
),

brands AS (
    SELECT DISTINCT brand_key
    FROM {{ ref('dim_brand') }}
),

channels AS (
    SELECT DISTINCT normalized_channel AS channel_group
    FROM {{ ref('utm_source_mapping') }}
),

spine AS (
    SELECT
        CAST(date_day AS DATE)  AS kpi_date,
        b.brand_key,
        c.channel_group
    FROM date_spine
    CROSS JOIN brands b
    CROSS JOIN channels c
)

SELECT * FROM spine
