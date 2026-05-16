-- tests/assert_clicks_not_exceed_impressions.sql
/*
  Test: Clicks must never exceed impressions
  ------------------------------------------
  A click requires an impression. If clicks > impressions on any paid row,
  it indicates a data join error or API data misalignment.
  Only applies to paid channels (meta, google).
*/
SELECT
    kpi_date,
    brand_key,
    channel_group,
    clicks,
    impressions
FROM {{ ref('fact_daily_kpis') }}
WHERE channel_group IN ('meta', 'google')
  AND impressions > 0          -- Only check rows with actual impression data
  AND clicks > impressions
