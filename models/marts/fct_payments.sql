-- depends_on: {{ ref('orders') }}, {{ ref('payments') }}, {{ ref('customers_history') }}, {{ ref('stg_order_events') }}, {{ ref('stg_payment_events') }}
{{ config(
    materialized='incremental',
    contract={'enforced': var('reload_columns', []) | length == 0},
    incremental_strategy='merge',
    unique_key='payment_id'
) }}

with changed as (
    {{ changed_orders() }}
),

payments as (
    select *
    from {{ ref('payments') }}
    where order_id in (select order_id from changed)
),

-- The order and customer columns are copied in, so one table answers "failures by gateway for completed orders".
orders as (
    select *
    from {{ ref('fct_orders') }}
    where order_id in (select order_id from changed)
),

final as (
    select
        p.payment_id,
        p.order_id,
        o.customer_id,
        row_number() over (partition by p.order_id order by p.payment_created_at, p.payment_id) as attempt_number,
        p.payment_method,
        coalesce(p.gateway, 'unknown') as gateway,
        p.status as payment_status,
        p.is_deleted as is_payment_deleted,
        cast(p.amount_cents / 100.0 as decimal(18, 2)) as amount_usd,
        p.payment_created_at,
        p.payment_date,
        hour(p.payment_created_at) as payment_hour,
        o.order_date,
        o.order_status,
        coalesce(o.is_deleted, false) as is_order_deleted,
        coalesce(o.is_test_current, false) as is_test_current,
        coalesce(o.is_test_at_order, false) as is_test_at_order,
        -- Finance's whole rule in one flag: a successful payment of an order that counts
        (coalesce(p.status = 'success', false) and coalesce(o.is_in_revenue, false)) as is_revenue_payment,
        o._order_loaded_at,
        p._loaded_at as _payment_loaded_at,
        o._customer_loaded_at,
        greatest(p._loaded_at, coalesce(o._loaded_at, p._loaded_at)) as _loaded_at
    from payments as p
    left join orders as o using (order_id)
)

select {{ reload_select('payment_id') }} from final
