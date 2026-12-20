{# the select every raw model runs on its landing folder: file columns as they are, plus the landing date, file and load time #}
{% macro landing_select(table) -%}
select
    * exclude (filename, process_date),
    process_date as _process_date,
    -- The path inside the landing folder, the same wherever the folder is mounted.
    regexp_extract(filename, '[^/]+/process_date=[^/]+/[^/]+$') as _source_file,
    -- The only clock in the project: when the row reached the warehouse (UTC).
    current_timestamp at time zone 'UTC' as _loaded_at
from {{ source('landing', table) }}
{%- endmacro %}
