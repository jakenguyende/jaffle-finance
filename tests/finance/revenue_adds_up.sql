-- The daily table holds exactly the revenue payments of the payment fact, no more, no less.
with daily as (
    select sum(amount) as amount from {{ ref('fct_daily_revenue') }}
),

payments as (
    select sum(amount_usd) as amount from {{ ref('fct_payments') }} where is_revenue_payment
)

select * from daily, payments where daily.amount is distinct from payments.amount
