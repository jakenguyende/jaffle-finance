{# a fact row is rebuilt when its order, any of its payments or its customer changed, not only its own record #}
{% macro changed_orders() -%}
    {%- if not is_incremental() -%}
        select order_id from {{ ref('orders') }}
        union
        select order_id from {{ ref('payments') }}
    {%- elif reload_active() -%}
        {#- in a reload the facts rebuild the orders whose events landed on the reload dates or match the reload ids -#}
        select order_id from {{ ref('stg_order_events') }}
        where {{ reload_where('order_id', ids={'reload_order_ids': 'order_id', 'reload_customer_ids': 'customer_id'}) }}
        union
        select order_id from {{ ref('stg_payment_events') }}
        where {{ reload_where('order_id', ids={'reload_payment_ids': 'payment_id', 'reload_order_ids': 'order_id'}) }}
    {%- else -%}
        {#- each input against its own last load time; inputs loaded at different times are not missed -#}
        select order_id from {{ ref('orders') }}
        where _loaded_at > (select coalesce(max(_order_loaded_at), timestamp '1900-01-01') from {{ this }})
        union
        select order_id from {{ ref('payments') }}
        where _loaded_at > (select coalesce(max(_payment_loaded_at), timestamp '1900-01-01') from {{ this }})
        union
        select o.order_id
        from {{ ref('orders') }} as o
        join {{ ref('customers_history') }} as h using (customer_id)
        where h._loaded_at > (select coalesce(max(_customer_loaded_at), timestamp '1900-01-01') from {{ this }})
    {%- endif -%}
{%- endmacro %}
