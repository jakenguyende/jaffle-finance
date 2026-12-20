{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['payment_id', 'lsn'],
    merge_update_condition='DBT_INTERNAL_SOURCE.ingested_at <= DBT_INTERNAL_DEST.ingested_at'
) }}

with new_events as (
    select * exclude (reject_reason)
    from {{ ref('base_payment_events') }}
    where reject_reason is null
      and {{ reload_where(['payment_id', 'lsn'], ids={'reload_payment_ids': 'payment_id', 'reload_order_ids': 'order_id'}) }}
    qualify row_number() over (partition by payment_id, lsn order by ingested_at, kafka_offset) = 1
),

-- payment deletes follow the order rule: filled from the payment's other events, also when those arrive later
events as (
    select * from new_events
    {% if is_incremental() %}
    union all
    select
        event_id, kafka_offset, op, lsn, source_ts, ingested_at, payment_id, order_id, payment_method, amount_cents,
        gateway, status, payment_created_at, _process_date, _source_file, (select max(_loaded_at) from new_events) as _loaded_at
    from {{ this }} as t
    where t.is_delete
      and t.order_id is null
      and t.payment_id in (select payment_id from new_events where op != 'd')
      and not exists (select 1 from new_events as n where n.payment_id = t.payment_id and n.lsn = t.lsn)
    {% endif %}
),

known_payments as (
    select payment_id, lsn, order_id, payment_method, amount_cents, payment_created_at
    from new_events
    where op != 'd'
    {% if is_incremental() %}
    union all
    select payment_id, lsn, order_id, payment_method, amount_cents, payment_created_at
    from {{ this }}
    where not is_delete
      and payment_id in (select payment_id from events where op = 'd')
    {% endif %}
),

payment_facts as (
    select
        payment_id,
        arg_max(order_id, lsn) as order_id,
        arg_max(payment_method, lsn) as payment_method,
        arg_max(amount_cents, lsn) as amount_cents,
        min(payment_created_at) as payment_created_at
    from known_payments
    group by payment_id
),

final as (
    select
        e.event_id,
        e.op,
        e.op = 'd' as is_delete,
        e.lsn,
        e.kafka_offset,
        e.source_ts,
        e.ingested_at,
        e.payment_id,
        case when e.op = 'd' then coalesce(e.order_id, f.order_id) else e.order_id end as order_id,
        case when e.op = 'd' then coalesce(e.payment_method, f.payment_method) else e.payment_method end as payment_method,
        case when e.op = 'd' then coalesce(e.amount_cents, f.amount_cents) else e.amount_cents end as amount_cents,
        e.gateway,
        e.status,
        case when e.op = 'd' then coalesce(e.payment_created_at, f.payment_created_at) else e.payment_created_at end as payment_created_at,
        e._process_date,
        e._source_file,
        e._loaded_at
    from events as e
    left join payment_facts as f using (payment_id)
)

select {{ reload_select(['payment_id', 'lsn'], keep=['ingested_at']) }} from final
