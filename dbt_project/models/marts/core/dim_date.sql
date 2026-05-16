-- models/marts/core/dim_date.sql
{{
    config(
        materialized='table',
        tags=['core', 'dimension']
    )
}}

/*
  dim_date
  --------
  Standard date dimension from project start date to 2 years in the future.
  Pre-calculates all date attributes used in reporting filters and GROUP BYs.
*/

WITH date_spine AS (
    {{
        dbt_utils.date_spine(
            datepart="day",
            start_date="cast('2023-01-01' as date)",
            end_date="cast('2027-12-31' as date)"
        )
    }}
)

SELECT
    CAST(date_day AS DATE)                          AS date_day,
    EXTRACT(YEAR FROM date_day)                     AS year,
    EXTRACT(MONTH FROM date_day)                    AS month,
    EXTRACT(DAY FROM date_day)                      AS day,
    EXTRACT(DAYOFWEEK FROM date_day)                AS day_of_week,  -- 1=Sun, 7=Sat
    FORMAT_DATE('%A', date_day)                     AS day_name,
    FORMAT_DATE('%B', date_day)                     AS month_name,
    FORMAT_DATE('%Y-%m', date_day)                  AS year_month,
    DATE_TRUNC(date_day, WEEK(MONDAY))              AS week_start,
    DATE_TRUNC(date_day, MONTH)                     AS month_start,
    DATE_TRUNC(date_day, QUARTER)                   AS quarter_start,
    DATE_TRUNC(date_day, YEAR)                      AS year_start,
    EXTRACT(WEEK FROM date_day)                     AS week_of_year,
    EXTRACT(QUARTER FROM date_day)                  AS quarter,
    CONCAT('Q', CAST(EXTRACT(QUARTER FROM date_day) AS STRING),
        ' ', CAST(EXTRACT(YEAR FROM date_day) AS STRING))   AS quarter_label,
    EXTRACT(DAYOFWEEK FROM date_day) IN (1, 7)      AS is_weekend,
    date_day = CURRENT_DATE()                       AS is_today,
    date_day < CURRENT_DATE()                       AS is_past

FROM date_spine
