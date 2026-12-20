-- one row per database change (order_id, lsn); a replay that lands later never replaces the first copy
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['order_id', 'lsn'],
    merge_update_condition='DBT_INTERNAL_SOURCE.ingested_at <= DBT_INTERNAL_DEST.ingested_at'
) }}

with new_events as (
    select * exclude (reject_reason)
    from {{ ref('base_order_events') }}
    where reject_reason is null
      and {{ reload_where(['order_id', 'lsn'], ids={'reload_order_ids': 'order_id'}) }}
    qualify row_number() over (partition by order_id, lsn order by ingested_at, kafka_offset) = 1
),

-- a stored delete that still misses its customer is written again when the order's other events arrive later
events as (
    select * from new_events
    {% if is_incremental() %}
    union all
    select
        event_id, kafka_offset, op, lsn, source_ts, ingested_at, order_id, customer_id, status, order_created_at,
        _process_date, _source_file, (select max(_loaded_at) from new_events) as _loaded_at
    from {{ this }} as t
    where t.is_delete
      and (t.customer_id is null or t.order_created_at is null)
      and t.order_id in (select order_id from new_events where op != 'd')
      and not exists (select 1 from new_events as n where n.order_id = t.order_id and n.lsn = t.lsn)
    {% endif %}
),

-- a delete event carries only the id; customer and created date come from the order's other events
known_orders as (
    select order_id, customer_id, order_created_at
    from new_events
    where op != 'd'
    {% if is_incremental() %}
    union all
    select order_id, customer_id, order_created_at
    from {{ this }}
    where not is_delete
      and order_id in (select order_id from events where op = 'd')
    {% endif %}
),

order_facts as (
    select order_id, max(customer_id) as customer_id, min(order_created_at) as order_created_at
    from known_orders
    group by order_id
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
        e.order_id,
        case when e.op = 'd' then coalesce(e.customer_id, f.customer_id) else e.customer_id end as customer_id,
        e.status,
        case when e.op = 'd' then coalesce(e.order_created_at, f.order_created_at) else e.order_created_at end as order_created_at,
        e._process_date,
        e._source_file,
        e._loaded_at
    from events as e
    left join order_facts as f using (order_id)
)

select {{ reload_select(['order_id', 'lsn'], keep=['ingested_at']) }} from final
