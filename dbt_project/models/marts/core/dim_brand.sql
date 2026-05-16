-- models/marts/core/dim_brand.sql
{{
    config(
        materialized='table',
        tags=['core', 'dimension']
    )
}}

/*
  dim_brand
  ---------
  Brand dimension table. Sourced from the brand_channel_mapping seed.
  Enriched with metadata from the CMS (first article date, total articles).
*/

WITH brands AS (
    SELECT DISTINCT
        brand_key,
        brand_id,
        brand_name,
        brand_label,
        primary_market,
        brand_url
    FROM {{ ref('brand_channel_mapping') }}
),

cms_stats AS (
    SELECT
        brand_key,
        MIN(published_date)             AS first_article_date,
        COUNT(DISTINCT article_id)      AS total_articles_published
    FROM {{ ref('stg_cms__articles') }}
    WHERE article_status = 'published'
    GROUP BY 1
)

SELECT
    b.brand_key,
    b.brand_id,
    b.brand_name,
    b.brand_label,
    b.primary_market,
    b.brand_url,
    c.first_article_date,
    COALESCE(c.total_articles_published, 0)     AS total_articles_published,
    CURRENT_TIMESTAMP()                         AS dbt_updated_at
FROM brands b
LEFT JOIN cms_stats c USING (brand_key)
