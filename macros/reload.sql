{# Reload vars: reload_start / reload_end (landing dates), reload_order_ids, reload_payment_ids, reload_customer_ids. #}

{# true when any reload var was passed; a reload replaces the normal "new rows only" filter #}
{% macro reload_active() -%}
    {{ return(var('reload_start', none) is not none or reload_ids_given()) }}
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

{# row filter for an incremental model's input: new rows, or the reload dates and ids, in any combination #}
{% macro reload_where(date_col='_process_date', ids={}) -%}
    {%- set start = var('reload_start', none) -%}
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
        1 = 1
    {%- else -%}
        1 = 1
        {%- if start is not none %}
        and {{ date_col }} between '{{ start }}' and '{{ var('reload_end', start) }}'
        {%- endif %}
        {%- if id_clauses | length > 0 %}
        and ({{ id_clauses | join(' or ') }})
        {%- elif reload_ids_given() %}
        {#- ids were given, but none of this input's keys: nothing to reload here #}
        and false
        {%- endif %}
        {%- if start is none and id_clauses | length == 0 %}
        and _loaded_at > (select coalesce(max(_loaded_at), timestamp '1900-01-01') from {{ this }})
        {%- endif %}
    {%- endif -%}
{%- endmacro %}
