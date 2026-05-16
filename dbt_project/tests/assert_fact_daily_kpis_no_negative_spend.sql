-- tests/assert_fact_daily_kpis_no_negative_spend.sql
/*
  Test: No negative spend in fact_daily_kpis
  ------------------------------------------
  spend_usd must always be >= 0.
  Negative values would indicate a micros conversion bug or bad source data.
  Returns rows that fail — dbt treats any returned rows as a test failure.
*/
SELECT
    kpi_date,
    brand_key,
    channel_group,
    spend_usd
FROM {{ ref('fact_daily_kpis') }}
WHERE spend_usd < 0
