{% snapshot snap_cms_articles %}
/*
  snap_cms_articles
  -----------------
  SCD Type 2 snapshot of CMS article metadata.

  Why snapshots?
  Articles can change after publication — recategorised, reassigned to a new
  author, updated title, changed URL slug. Without a snapshot, we only ever
  see the current state. With a snapshot, we can answer:
  "What was this article's category when it received peak traffic in March?"

  Strategy: timestamp — dbt compares updated_at on each run.
  When a change is detected:
  - The current record's dbt_valid_to is set to now
  - A new record is inserted with dbt_valid_from = now, dbt_valid_to = NULL
  Records with dbt_valid_to = NULL are the current (active) versions.

  Query pattern for current state:
    SELECT * FROM snap_cms_articles WHERE dbt_valid_to IS NULL

  Query pattern for point-in-time:
    SELECT * FROM snap_cms_articles
    WHERE '2024-03-15' BETWEEN dbt_valid_from AND COALESCE(dbt_valid_to, CURRENT_DATE())
*/
    {{
        config(
            target_schema='snapshots',
            strategy='timestamp',
            unique_key='article_id',
            updated_at='updated_at',
            invalidate_hard_deletes=True
        )
    }}

    SELECT
        article_id,
        brand_key,
        title,
        author_id,
        category_id,
        status,
        url_slug,
        word_count,
        published_at,
        updated_at
    FROM {{ source('raw_cms', 'articles') }}

{% endsnapshot %}
