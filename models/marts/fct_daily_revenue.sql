-- a small table rebuilt each run; a past day can change (a return, a test flag)
{{ config(materialized='table') }}

select
    order_date,
    payment_method,
    cast(count(distinct order_id) as integer) as order_count,
    cast(sum(amount_usd) as decimal(18, 2)) as amount
from {{ ref('fct_payments') }}
where is_revenue_payment
group by order_date, payment_method
