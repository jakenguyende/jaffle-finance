{# whole numbers only; try_cast would round '12.50' to 13 without any error, and a number too big becomes null #}
{% macro safe_bigint(column) -%}
    case when regexp_full_match(trim({{ column }}), '-?[0-9]+') then try_cast(trim({{ column }}) as bigint) end
{%- endmacro %}

{% macro safe_int(column) -%}
    try_cast({{ safe_bigint(column) }} as integer)
{%- endmacro %}

{# timestamps are stored in UTC; a value with an offset (+07:00) is converted, not cut #}
{% macro utc_timestamp(column) -%}
    try_cast({{ column }} as timestamptz) at time zone 'UTC'
{%- endmacro %}

{# shared CDC reject rules; each table adds its own rules in extra_rules #}
{% macro cdc_reject_reason(extra_rules=[]) -%}
    case
        when op is null or op not in ('r', 'c', 'u', 'd') then 'unknown op'
        when {{ safe_int('id') }} is null then 'id missing or not an integer'
        when {{ safe_bigint('lsn') }} is null then 'lsn missing or not an integer'
        when {{ utc_timestamp('ingested_at') }} is null then 'ingested_at not a timestamp'
        when op != 'd' and {{ utc_timestamp('created_at') }} is null then 'created_at not a timestamp'
        when op != 'd' and nullif(trim(status), '') is null then 'status missing'
        {%- for rule in extra_rules %}
        when {{ rule.when }} then '{{ rule.reason }}'
        {%- endfor %}
    end
{%- endmacro %}

{# a column that is not in every file (gateway) is read when it exists, else null #}
{% macro column_or_null(relation, column, data_type='varchar') -%}
    {%- set names = adapter.get_columns_in_relation(relation) | map(attribute='name') | map('lower') | list -%}
    {%- if column | lower in names -%}
        nullif(trim({{ column }}), '')
    {%- else -%}
        cast(null as {{ data_type }})
    {%- endif -%}
{%- endmacro %}
