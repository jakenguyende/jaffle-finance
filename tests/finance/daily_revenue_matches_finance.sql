-- every cell must match Finance; a known source issue is listed in a seed, so it is visible and does not fail the build
with finance as (
    select * from {{ ref('finance_daily_revenue') }}
),

ours as (
    select *
    from {{ ref('fct_daily_revenue') }}
    where order_date between (select min(order_date) from finance) and (select max(order_date) from finance)
),

compared as (
    select
        coalesce(f.order_date, o.order_date) as order_date,
        coalesce(f.payment_method, o.payment_method) as payment_method,
        f.order_count as finance_order_count,
        o.order_count as our_order_count,
        f.amount as finance_amount,
        o.amount as our_amount
    from finance as f
    full join ours as o
        on o.order_date = f.order_date and o.payment_method = f.payment_method
)

select c.*
from compared as c
-- compare only once the data has landed past Finance's last day; after batch 1 the week is not complete yet
where (select max(_process_date) from {{ ref('raw_cdc_payments') }}) > (select max(order_date) from finance)
  and (c.finance_amount is distinct from c.our_amount or c.finance_order_count is distinct from c.our_order_count)
  and not exists (
      select 1 from {{ ref('known_data_issues') }} as k
      where k.check_name = 'finance_daily_revenue'
        and k.order_date = c.order_date
        and k.payment_method = c.payment_method
        -- Missing payments can only make our numbers lower; anything else is a new difference.
        and c.our_amount < c.finance_amount
        and c.our_order_count <= c.finance_order_count
  )
