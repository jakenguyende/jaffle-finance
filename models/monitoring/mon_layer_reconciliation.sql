-- counts and sums that must agree between layers; any difference means a row was lost or doubled
with checks as (
    select
        'order changes: raw (clean, distinct) = staging' as check_name,
        (select count(distinct (order_id, lsn)) from {{ ref('base_order_events') }} where reject_reason is null) as expected,
        (select count(*) from {{ ref('stg_order_events') }}) as actual
    union all
    select
        'payment changes: raw (clean, distinct) = staging',
        (select count(distinct (payment_id, lsn)) from {{ ref('base_payment_events') }} where reject_reason is null),
        (select count(*) from {{ ref('stg_payment_events') }})
    union all
    select
        'orders: staging ids = core orders',
        (select count(distinct order_id) from {{ ref('stg_order_events') }}),
        (select count(*) from {{ ref('orders') }})
    union all
    select
        'payments: staging ids = core payments',
        (select count(distinct payment_id) from {{ ref('stg_payment_events') }}),
        (select count(*) from {{ ref('payments') }})
    union all
    select
        'orders: core = fct_orders',
        (select count(*) from {{ ref('orders') }}),
        (select count(*) from {{ ref('fct_orders') }})
    union all
    select
        'payments: core = fct_payments',
        (select count(*) from {{ ref('payments') }}),
        (select count(*) from {{ ref('fct_payments') }})
    union all
    select
        'revenue cents: fct_payments = fct_daily_revenue',
        (select cast(sum(amount_usd) * 100 as bigint) from {{ ref('fct_payments') }} where is_revenue_payment),
        (select cast(sum(amount) * 100 as bigint) from {{ ref('fct_daily_revenue') }})
)

select *, actual - expected as difference
from checks
