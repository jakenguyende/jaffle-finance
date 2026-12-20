{# rows of the incremental build and of a fresh build from all files, compared both ways; load times differ by nature #}
{% macro matches_full_build(model) -%}
    {%- set columns = [] -%}
    {%- for column in adapter.get_columns_in_relation(model) if not column.name.endswith('_loaded_at') -%}
        {%- do columns.append(column.name) -%}
    {%- endfor -%}
    {%- set full = 'full_build.' ~ model.schema ~ '.' ~ model.identifier -%}
    {%- set column_list = columns | join(', ') -%}
    with only_incremental as (
        select {{ column_list }} from {{ model }}
        except all
        select {{ column_list }} from {{ full }}
    ),
    only_full as (
        select {{ column_list }} from {{ full }}
        except all
        select {{ column_list }} from {{ model }}
    )
    select 'only in incremental' as found, * from only_incremental
    union all
    select 'only in full build', * from only_full
{%- endmacro %}
