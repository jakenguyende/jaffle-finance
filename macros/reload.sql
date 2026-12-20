{# Reload vars: reload_start / reload_end (landing dates), reload_order_ids, reload_payment_ids, reload_customer_ids, reload_columns. #}

{# true when any reload var was passed; a reload replaces the normal "new rows only" filter #}
{% macro reload_active() -%}
    {%- set ns = namespace(active=var('reload_start', none) is not none or var('reload_columns', []) | length > 0) -%}
    {%- if reload_ids_given() -%}{%- set ns.active = true -%}{%- endif -%}
    {{ return(ns.active) }}
{%- endmacro %}

{% macro reload_id_values(var_name) -%}
    {%- set values = var(var_name, []) -%}
    {{ return([values] if values is number else values) }}
{%- endmacro %}

{% macro reload_ids_given() -%}
    {%- set ns = namespace(given=false) -%}
    {%- for name in ['reload_order_ids', 'reload_payment_ids', 'reload_customer_ids'] -%}
        {%- if reload_id_values(name) | length > 0 -%}{%- set ns.given = true -%}{%- endif -%}
    {%- endfor -%}
    {{ return(ns.given) }}
{%- endmacro %}

{% macro _key_expr(key) -%}
    {%- if key is string -%}{{ key }}{%- else -%}({{ key | join(', ') }}){%- endif -%}
{%- endmacro %}

{# row filter for an incremental model's input: new rows, or the reload dates / ids / columns, in any combination #}
{% macro reload_where(key, date_col='_process_date', ids={}) -%}
    {%- set start = var('reload_start', none) -%}
    {%- set cols = var('reload_columns', []) -%}
    {%- if var('reload_end', none) is not none and start is none -%}
        {%- do exceptions.raise_compiler_error('reload_end needs reload_start') -%}
    {%- endif -%}
    {%- set id_clauses = [] -%}
    {%- for var_name, column in ids.items() -%}
        {%- set values = reload_id_values(var_name) -%}
        {%- if values | length > 0 -%}
            {%- do id_clauses.append(column ~ ' in (' ~ (values | join(', ')) ~ ')') -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if not is_incremental() -%}
        true
    {%- else -%}
        true
        {%- if start is not none %}
        and {{ date_col }} between '{{ start }}' and '{{ var('reload_end', start) }}'
        {%- endif %}
        {%- if id_clauses | length > 0 %}
        and ({{ id_clauses | join(' or ') }})
        {%- elif reload_ids_given() %}
        {#- ids were given, but none of this input's keys: nothing to reload here #}
        and false
        {%- endif %}
        {%- if start is none and id_clauses | length == 0 and cols | length == 0 %}
        and _loaded_at > (select coalesce(max(_loaded_at), timestamp '1900-01-01') from {{ this }})
        {%- endif %}
        {%- if cols | length > 0 %}
        and {{ _key_expr(key) }} in (select {{ _key_expr(key) }} from {{ this }})
        {%- endif %}
    {%- endif -%}
{%- endmacro %}

{# in a column reload only the key, the merge-guard columns and the listed columns leave the model #}
{% macro reload_select(key, keep=[]) -%}
    {%- set cols = var('reload_columns', []) -%}
    {%- if cols | length > 0 and not is_incremental() and execute -%}
        {%- do exceptions.raise_compiler_error('reload_columns updates stored rows; ' ~ this ~ ' must be built first') -%}
    {%- endif -%}
    {%- if cols | length > 0 and is_incremental() -%}
        {%- set keys = [key] if key is string else key -%}
        {{ (keys + keep + cols) | unique | join(', ') }}
    {%- else -%}
        *
    {%- endif -%}
{%- endmacro %}
