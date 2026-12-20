-- statuses only move forward in lsn order; a step back points to an ordering bug
{{ config(severity='warn') }}

with ranked as (
    select
        order_id as id,
        'orders' as table_name,
        lsn,
        case status
            when 'placed' then 1 when 'shipped' then 2 when 'completed' then 3
            when 'return_pending' then 4 when 'returned' then 5
        end as step
    from {{ ref('stg_order_events') }}
    where not is_delete
    union all
    select payment_id, 'payments', lsn, case status when 'pending' then 1 when 'success' then 2 when 'failed' then 2 end
    from {{ ref('stg_payment_events') }}
),

compared as (
    select *, lag(step) over (partition by table_name, id order by lsn) as previous_step
    from ranked
)

select * from compared where step < previous_step
