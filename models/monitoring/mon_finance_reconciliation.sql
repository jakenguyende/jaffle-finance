-- every Finance cell next to ours, with the reason when they differ
with finance as (
    select * from {{ ref('finance_daily_revenue') }}
),

ours as (
    select * from {{ ref('fct_daily_revenue') }}
    where order_date between (select min(order_date) from finance) and (select max(order_date) from finance)
)

select
    coalesce(f.order_date, o.order_date) as order_date,
    coalesce(f.payment_method, o.payment_method) as payment_method,
    f.order_count as finance_order_count,
    o.order_count as our_order_count,
    f.amount as finance_amount,
    o.amount as our_amount,
    coalesce(o.amount, 0) - coalesce(f.amount, 0) as amount_difference,
    case
        when f.amount is not distinct from o.amount and f.order_count is not distinct from o.order_count then 'match'
        when k.issue_id is not null then 'known issue ' || k.issue_id
        else 'mismatch'
    end as status,
    k.description as known_issue
from finance as f
full join ours as o on o.order_date = f.order_date and o.payment_method = f.payment_method
left join {{ ref('known_data_issues') }} as k
    on k.check_name = 'finance_daily_revenue'
   and k.order_date = coalesce(f.order_date, o.order_date)
   and k.payment_method = coalesce(f.payment_method, o.payment_method)
