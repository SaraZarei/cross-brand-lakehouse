-- models/marts/editorial/mart_content_performance.sql
{{
    config(
        materialized='table',
        tags=['editorial', 'mart']
    )
}}

/*
  mart_content_performance
  ------------------------
  Article-level content performance mart for editorial reporting.
  One row per (view_date, brand_key, article_id).

  Sources:
  - int_content_performance_daily → page views joined to CMS articles
  - dim_brand                     → brand metadata

  Used by:
  - Editorial dashboards (article performance, top content)
  - Content team weekly reports
  - SEO performance tracking (organic traffic per article)
*/

WITH content AS (
    SELECT
        view_date,
        brand_key,
        article_id,
        article_title,
        published_date,
        word_count_bucket,
        category_id,
        author_id,
        days_since_published,
        page_views,
        unique_visitors,
        avg_engagement_seconds
    FROM {{ ref('int_content_performance_daily') }}
),

final AS (
    SELECT
        c.view_date,
        c.brand_key,
        b.brand_name,
        b.brand_label,
        b.primary_market,

        -- Article metadata
        c.article_id,
        c.article_title,
        c.published_date,
        c.word_count_bucket,
        c.category_id,
        c.author_id,
        c.days_since_published,

        -- Is this article new today?
        c.published_date = c.view_date          AS is_published_today,

        -- Performance metrics
        c.page_views,
        c.unique_visitors,
        c.avg_engagement_seconds,

        -- Engagement quality tier
        CASE
            WHEN c.avg_engagement_seconds >= 180    THEN 'high'
            WHEN c.avg_engagement_seconds >= 60     THEN 'medium'
            ELSE 'low'
        END                                         AS engagement_tier,

        CURRENT_TIMESTAMP()                         AS dbt_updated_at

    FROM content c
    LEFT JOIN {{ ref('dim_brand') }} b USING (brand_key)
)

SELECT * FROM final
