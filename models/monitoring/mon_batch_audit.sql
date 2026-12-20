-- one row per table and landing day: what arrived, what was a replay, what was rejected, what reached staging
with raw_rows as (
    select 'cdc_orders' as table_name, _process_date, order_id as id, lsn, reject_reason, _loaded_at
    from {{ ref('base_order_events') }}
    union all
    select 'cdc_payments', _process_date, payment_id, lsn, reject_reason, _loaded_at
    from {{ ref('base_payment_events') }}
),

staged as (
    select 'cdc_orders' as table_name, _process_date, count(*) as staged_rows
    from {{ ref('stg_order_events') }} group by all
    union all
    select 'cdc_payments', _process_date, count(*)
    from {{ ref('stg_payment_events') }} group by all
),

summary as (
    select
        table_name,
        _process_date,
        count(*) as raw_rows,
        count(distinct (id, lsn)) filter (where reject_reason is null) as distinct_changes,
        count(*) filter (where reject_reason is null) - count(distinct (id, lsn)) filter (where reject_reason is null) as replayed_rows,
        count(*) filter (where reject_reason is not null) as rejected_rows,
        max(_loaded_at) as loaded_at
    from raw_rows
    group by table_name, _process_date
)

select s.*, coalesce(t.staged_rows, 0) as staged_rows
from summary as s
left join staged as t using (table_name, _process_date)
