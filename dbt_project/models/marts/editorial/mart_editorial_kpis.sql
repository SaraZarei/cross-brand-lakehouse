-- models/marts/editorial/mart_editorial_kpis.sql
{{
    config(
        materialized='table',
        tags=['editorial', 'mart']
    )
}}

/*
  mart_editorial_kpis
  -------------------
  Brand-level editorial KPI rollup — daily grain.
  One row per (view_date, brand_key).

  Aggregates article-level content performance into brand-level
  editorial metrics for management dashboards and weekly reporting.

  Sources:
  - int_content_performance_daily → article-level daily performance
  - dim_brand                     → brand metadata

  Used by:
  - Editorial management dashboards
  - Cross-brand content performance comparison
  - Monthly editorial reports
*/

WITH daily_brand AS (
    SELECT
        view_date,
        brand_key,
        COUNT(DISTINCT article_id)              AS articles_with_views,
        SUM(page_views)                         AS total_page_views,
        SUM(unique_visitors)                    AS total_unique_visitors,
        AVG(avg_engagement_seconds)             AS avg_engagement_seconds,

        -- New content published today (joined via published_date = view_date)
        COUNT(DISTINCT CASE
            WHEN published_date = view_date
            THEN article_id
        END)                                    AS articles_published_today,

        -- Engagement quality breakdown
        COUNT(DISTINCT CASE
            WHEN avg_engagement_seconds >= 180 THEN article_id
        END)                                    AS high_engagement_articles,

        COUNT(DISTINCT CASE
            WHEN avg_engagement_seconds < 60 THEN article_id
        END)                                    AS low_engagement_articles

    FROM {{ ref('int_content_performance_daily') }}
    GROUP BY 1, 2
),

final AS (
    SELECT
        d.view_date,
        d.brand_key,
        b.brand_name,
        b.brand_label,
        b.primary_market,
        b.total_articles_published              AS cumulative_articles_published,

        -- Daily content metrics
        d.articles_with_views,
        d.total_page_views,
        d.total_unique_visitors,
        d.avg_engagement_seconds,
        d.articles_published_today,
        d.high_engagement_articles,
        d.low_engagement_articles,

        -- Derived ratios
        {{ safe_divide('d.high_engagement_articles', 'd.articles_with_views') }}
                                                AS high_engagement_rate,
        {{ safe_divide('d.total_page_views', 'd.articles_with_views') }}
                                                AS avg_views_per_article,

        CURRENT_TIMESTAMP()                     AS dbt_updated_at

    FROM daily_brand d
    LEFT JOIN {{ ref('dim_brand') }} b USING (brand_key)
)

SELECT * FROM final
