{{
    config(
        materialized='incremental',
        unique_key=['kpi_date', 'brand_key', 'channel_group'],
        on_schema_change='fail',
        partition_by={'field': 'kpi_date', 'data_type': 'date'},
        cluster_by=['brand_key', 'channel_group'],
        tags=['core', 'mart', 'daily']
    )
}}

/*
  fact_daily_kpis
  ---------------
  The central fact table for cross-brand marketing & content reporting.

  Grain: One row per (kpi_date, brand_key, channel_group)

  Sources:
  - int_brand_channel_spine   → complete date × brand × channel grid (zero-fill)
  - stg_ga4__sessions         → session and user counts by channel
  - int_ad_spend_daily        → impressions, clicks, spend (Meta + Google)
  - int_content_performance_daily → article publishes and content page views

  Incremental strategy:
  - Processes only the last {{ var('lookback_days') }} days on each run
  - Lookback covers Meta Ads late data revisions (up to 3 days)
  - Unique key (kpi_date, brand_key, channel_group) merges on re-run — no duplicates
  - Full refresh available via: dbt run --full-refresh --select fact_daily_kpis

  Performance:
  - Partitioned by kpi_date → date-range queries scan only relevant partitions
  - Clustered by brand_key, channel_group → brand + channel filters are fast
  - COALESCE(x, 0) ensures no NULLs in metric columns for clean aggregation
*/

WITH spine AS (
    SELECT * FROM {{ ref('int_brand_channel_spine') }}
    -- In incremental runs, only keep the lookback window
    {% if is_incremental() %}
    WHERE kpi_date >= DATE_SUB(CURRENT_DATE(), INTERVAL {{ var('lookback_days') }} DAY)
    {% endif %}
),

sessions AS (
    SELECT
        session_date,
        brand_key,
        channel_group,
        COUNT(DISTINCT session_id)          AS sessions,
        COUNT(DISTINCT user_pseudo_id)      AS users
    FROM {{ ref('stg_ga4__sessions') }}
    {% if is_incremental() %}
    WHERE session_date >= DATE_SUB(CURRENT_DATE(), INTERVAL {{ var('lookback_days') }} DAY)
    {% endif %}
    GROUP BY 1, 2, 3
),

spend AS (
    SELECT
        spend_date,
        brand_key,
        platform                            AS channel_group,
        SUM(impressions)                    AS impressions,
        SUM(clicks)                         AS clicks,
        SUM(spend_usd)                      AS spend_usd,
        SUM(conversions)                    AS conversions,
        SUM(conversions_value)              AS conversions_value
    FROM {{ ref('int_ad_spend_daily') }}
    {% if is_incremental() %}
    WHERE spend_date >= DATE_SUB(CURRENT_DATE(), INTERVAL {{ var('lookback_days') }} DAY)
    {% endif %}
    GROUP BY 1, 2, 3
),

content AS (
    SELECT
        view_date,
        brand_key,
        COUNT(DISTINCT article_id)          AS articles_with_views,
        SUM(page_views)                     AS content_page_views,
        SUM(unique_visitors)                AS content_unique_visitors,
        AVG(avg_engagement_seconds)         AS avg_content_engagement_seconds
    FROM {{ ref('int_content_performance_daily') }}
    {% if is_incremental() %}
    WHERE view_date >= DATE_SUB(CURRENT_DATE(), INTERVAL {{ var('lookback_days') }} DAY)
    {% endif %}
    GROUP BY 1, 2
),

final AS (
    SELECT
        spine.kpi_date,
        spine.brand_key,
        spine.channel_group,

        -- Session metrics (from GA4)
        COALESCE(s.sessions, 0)             AS sessions,
        COALESCE(s.users, 0)                AS users,

        -- Paid media metrics (from Meta + Google, zero for organic channels)
        COALESCE(sp.impressions, 0)         AS impressions,
        COALESCE(sp.clicks, 0)              AS clicks,
        COALESCE(sp.spend_usd, 0)           AS spend_usd,
        COALESCE(sp.conversions, 0)         AS conversions,
        COALESCE(sp.conversions_value, 0)   AS conversions_value,

        -- Derived paid metrics (NULL-safe division)
        {{ safe_divide('sp.clicks', 'sp.impressions') }}            AS ctr,
        {{ safe_divide('sp.spend_usd', 'sp.clicks') }}              AS cpc,
        {{ safe_divide('sp.spend_usd', 'sp.impressions') }} * 1000  AS cpm,
        {{ safe_divide('sp.conversions_value', 'sp.spend_usd') }}   AS roas,
        {{ safe_divide('sp.spend_usd', 's.sessions') }}             AS cost_per_session,

        -- Content metrics (organic_search channel; zero for paid channels)
        COALESCE(c.articles_with_views, 0)              AS articles_with_views,
        COALESCE(c.content_page_views, 0)               AS content_page_views,
        COALESCE(c.content_unique_visitors, 0)          AS content_unique_visitors,
        c.avg_content_engagement_seconds,

        CURRENT_TIMESTAMP()                             AS dbt_updated_at

    FROM spine
    LEFT JOIN sessions s
        ON spine.kpi_date    = s.session_date
        AND spine.brand_key   = s.brand_key
        AND spine.channel_group = s.channel_group
    LEFT JOIN spend sp
        ON spine.kpi_date    = sp.spend_date
        AND spine.brand_key   = sp.brand_key
        AND spine.channel_group = sp.channel_group
    LEFT JOIN content c
        ON spine.kpi_date    = c.view_date
        AND spine.brand_key   = c.brand_key
)

SELECT * FROM final
