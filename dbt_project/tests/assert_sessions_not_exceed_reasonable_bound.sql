-- tests/assert_sessions_not_exceed_reasonable_bound.sql
/*
  Test: Sessions per brand-day within reasonable bounds
  -----------------------------------------------------
  Catches pipeline fanout bugs where a JOIN multiplied rows unexpectedly.
  A single brand should never have more than 5 million sessions in one day.
  Adjust threshold if a brand legitimately grows beyond this.
*/
SELECT
    session_date,
    brand_key,
    channel_group,
    sessions
FROM {{ ref('fact_daily_kpis') }}
WHERE sessions > 5000000
