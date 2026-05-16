-- macros/generate_surrogate_key.sql
{% macro generate_surrogate_key(field_list) %}
/*
  generate_surrogate_key
  ----------------------
  Thin wrapper around dbt_utils.generate_surrogate_key that adds
  project-level documentation and consistent null handling.

  All fields are cast to STRING and COALESCE'd to 'null' before hashing
  so that NULL values produce a deterministic (not random) key.

  Usage:
    {{ generate_surrogate_key(['date_col', 'brand_key', 'channel_group']) }}
*/
    {{ dbt_utils.generate_surrogate_key(field_list) }}
{% endmacro %}


-- macros/test_is_positive.sql
{% macro test_is_positive(model, column_name) %}
/*
  test_is_positive (generic test)
  --------------------------------
  Fails if any row has a value <= 0 for the given column.
  Use for metrics that must always be strictly positive (e.g. spend, impressions).

  Usage in schema.yml:
    columns:
      - name: spend_usd
        tests:
          - is_positive
*/
    SELECT *
    FROM {{ model }}
    WHERE {{ column_name }} IS NOT NULL
      AND {{ column_name }} <= 0
{% endmacro %}


-- macros/assert_row_count.sql
{% macro assert_row_count(model, min_rows, partition_col=None, partition_val=None) %}
/*
  assert_row_count
  ----------------
  Raises a test failure if the model has fewer than min_rows rows.
  Optionally scoped to a specific partition.

  Usage (singular test):
    SELECT * FROM {{ assert_row_count(ref('fact_daily_kpis'), 100) }}
*/
    SELECT COUNT(*) AS actual_rows, {{ min_rows }} AS expected_min
    FROM {{ model }}
    {% if partition_col and partition_val %}
    WHERE {{ partition_col }} = '{{ partition_val }}'
    {% endif %}
    HAVING COUNT(*) < {{ min_rows }}
{% endmacro %}


-- macros/get_column_max.sql
{% macro get_column_max(model, column_name) %}
/*
  get_column_max
  --------------
  Returns the maximum value of a column in a model.
  Used in analyses and monitoring queries.
*/
    SELECT MAX({{ column_name }}) FROM {{ model }}
{% endmacro %}
