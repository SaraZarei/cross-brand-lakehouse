{{
    config(
        materialized='view',
        tags=['cms', 'staging']
    )
}}

/*
  stg_cms__articles
  -----------------
  Cleans article metadata from the CMS PostgreSQL source.

  Source: raw.articles (extracted from RDS read replica via Python/psycopg2)
  Grain: One row per article (current state — use snap_cms_articles for history)

  Key transformations:
  - Normalises article_status to four accepted values
  - Cleans and lowercases URL slug for joining to GA4 page_url_clean
  - Derives word_count buckets for content length segmentation
  - Maps brand_id integer to brand_key slug for consistency across the project
*/

WITH source AS (
    SELECT * FROM {{ source('raw_cms', 'articles') }}
),

cleaned AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['brand_id', 'article_id']) }}
                                                AS article_key,

        CAST(article_id AS STRING)              AS article_id,

        -- Map numeric brand_id to slug via seeds reference
        bm.brand_key,

        TRIM(title)                             AS article_title,
        CAST(author_id AS STRING)               AS author_id,
        CAST(category_id AS STRING)             AS category_id,

        -- Normalise status strings from various CMS states
        CASE
            WHEN LOWER(TRIM(status)) IN ('live', 'published', 'active') THEN 'published'
            WHEN LOWER(TRIM(status)) IN ('draft', 'in_progress', 'wip')  THEN 'draft'
            WHEN LOWER(TRIM(status)) IN ('archived', 'deleted', 'removed') THEN 'archived'
            ELSE 'unpublished'
        END                                     AS article_status,

        -- Clean URL slug for GA4 join
        LOWER(TRIM(REGEXP_REPLACE(url_slug, r'\s+', '-')))
                                                AS url_slug_clean,

        CAST(word_count AS INT64)               AS word_count,

        -- Segment articles by length
        CASE
            WHEN CAST(word_count AS INT64) < 300   THEN 'short'
            WHEN CAST(word_count AS INT64) < 1000  THEN 'medium'
            WHEN CAST(word_count AS INT64) < 2500  THEN 'long'
            ELSE 'longform'
        END                                     AS word_count_bucket,

        TIMESTAMP(published_at)                 AS published_at,
        TIMESTAMP(updated_at)                   AS updated_at,
        DATE(published_at)                      AS published_date,

        CURRENT_TIMESTAMP()                     AS _loaded_at

    FROM source s
    -- Join seed table to resolve brand_id → brand_key
    LEFT JOIN {{ ref('brand_channel_mapping') }} bm
        ON CAST(s.brand_id AS STRING) = bm.brand_id
    WHERE article_id IS NOT NULL
)

SELECT * FROM cleaned
