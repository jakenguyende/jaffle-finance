-- depends_on: {{ ref('orders') }}, {{ ref('payments') }}, {{ ref('customers_history') }}, {{ ref('stg_order_events') }}, {{ ref('stg_payment_events') }}
{{ config(
    materialized='incremental',
    contract={'enforced': var('reload_columns', []) | length == 0},
    incremental_strategy='merge',
    unique_key='order_id'
) }}

with changed as (
    {{ changed_orders() }}
),

orders as (
    select o.*
    from {{ ref('orders') }} as o
    where o.order_id in (select order_id from changed)
),

payment_summary as (
    select
        order_id,
        count(*) filter (where not is_deleted) as payment_attempts,
        count(*) filter (where status = 'failed') as failed_attempts,
        count(*) filter (where status = 'success') as successful_payments,
        cast(coalesce(sum(amount_cents) filter (where status = 'success'), 0) / 100.0 as decimal(18, 2)) as paid_amount_usd,
        max(_loaded_at) as _loaded_at
    from {{ ref('payments') }}
    where order_id in (select order_id from changed)
    group by order_id
),

-- test flag both as the customer is now (Finance's rule) and as it was when the order was placed
customer_now as (
    select customer_id, is_test, _loaded_at
    from {{ ref('customers_history') }}
    where is_current
),

customer_at_order as (
    select o.order_id, h.is_test
    from orders as o
    join {{ ref('customers_history') }} as h
        on h.customer_id = o.customer_id
       and o.order_created_at >= h.valid_from
       and o.order_created_at < coalesce(h.valid_to, timestamp '9999-12-31')
),

final as (
    select
        o.order_id,
        o.customer_id,
        o.order_created_at,
        o.order_date,
        hour(o.order_created_at) as order_hour,
        case when o.is_deleted then 'deleted' else o.status end as order_status,
        o.is_deleted,
        c.customer_id is not null as is_known_customer,
        coalesce(c.is_test, false) as is_test_current,
        coalesce(a.is_test, false) as is_test_at_order,
        coalesce(p.payment_attempts, 0) as payment_attempts,
        coalesce(p.failed_attempts, 0) as failed_attempts,
        coalesce(p.successful_payments, 0) as successful_payments,
        coalesce(p.paid_amount_usd, 0) as paid_amount_usd,
        p.order_id is not null as has_payment,
        -- Finance's order rule in one flag: not deleted, not returned, not a test customer today
        (not o.is_deleted and coalesce(o.status, '') != 'returned' and not coalesce(c.is_test, false)) as is_in_revenue,
        -- one load time per input, so each input is compared with its own last load on the next run
        o._loaded_at as _order_loaded_at,
        p._loaded_at as _payment_loaded_at,
        c._loaded_at as _customer_loaded_at,
        greatest(o._loaded_at, coalesce(p._loaded_at, o._loaded_at), coalesce(c._loaded_at, o._loaded_at)) as _loaded_at
    from orders as o
    left join payment_summary as p using (order_id)
    left join customer_now as c on c.customer_id = o.customer_id
    left join customer_at_order as a using (order_id)
)

select {{ reload_select('order_id') }} from final
