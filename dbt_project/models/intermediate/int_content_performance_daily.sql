{{
    config(
        materialized='table',
        tags=['intermediate', 'editorial'],
        partition_by={'field': 'view_date', 'data_type': 'date'},
        cluster_by=['brand_key']
    )
}}

/*
  int_content_performance_daily
  -----------------------------
  Joins CMS article metadata with GA4 page views by URL matching.
  Produces daily content performance at the article level.

  URL join strategy:
  GA4 records the full URL (https://brand-a.com/articles/my-article).
  CMS stores only the slug (my-article).
  We strip protocol + domain from GA4 URLs and compare to the CMS slug.
  This is imperfect — CMS URL structures vary — so we use a LEFT JOIN and
  surface unmatched page views as brand-level aggregates without article_id.

  Grain: One row per (view_date, article_id, brand_key)
*/

WITH page_views AS (
    SELECT
        session_date                AS view_date,
        brand_key,
        -- Extract slug from full URL: take everything after the last /
        REGEXP_EXTRACT(
            page_url_clean,
            r'/([^/]+)/?$'
        )                           AS url_slug_extracted,
        COUNT(*)                    AS page_views,
        COUNT(DISTINCT user_pseudo_id) AS unique_visitors,
        AVG(engagement_time_seconds)   AS avg_engagement_seconds
    FROM {{ ref('stg_ga4__page_views') }}
    GROUP BY 1, 2, 3
),

articles AS (
    SELECT
        article_id,
        brand_key,
        url_slug_clean,
        article_title,
        author_id,
        category_id,
        word_count,
        word_count_bucket,
        published_at,
        published_date
    FROM {{ ref('stg_cms__articles') }}
    WHERE article_status = 'published'
),

joined AS (
    SELECT
        pv.view_date,
        pv.brand_key,
        a.article_id,
        a.article_title,
        a.author_id,
        a.category_id,
        a.word_count,
        a.word_count_bucket,
        a.published_date,

        -- Days since publication — useful for recency analysis
        DATE_DIFF(pv.view_date, a.published_date, DAY)  AS days_since_published,

        pv.page_views,
        pv.unique_visitors,
        pv.avg_engagement_seconds
    FROM page_views pv
    LEFT JOIN articles a
        ON pv.brand_key = a.brand_key
        AND pv.url_slug_extracted = a.url_slug_clean
)

SELECT
    {{ dbt_utils.generate_surrogate_key([
        'view_date', 'brand_key', 'COALESCE(article_id, "unknown")'
    ]) }}               AS content_perf_key,
    *,
    CURRENT_TIMESTAMP() AS _loaded_at
FROM joined
