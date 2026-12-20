-- the event with the highest lsn wins; the merge never lets an older event replace a newer one
-- the contract checks names and types on every normal run; a column reload is narrower on purpose, so it skips the check
{{ config(
    materialized='incremental',
    contract={'enforced': var('reload_columns', []) | length == 0},
    incremental_strategy='merge',
    unique_key='order_id',
    merge_update_condition='DBT_INTERNAL_SOURCE.lsn >= DBT_INTERNAL_DEST.lsn'
) }}

with new_events as (
    select *
    from {{ ref('stg_order_events') }}
    where {{ reload_where('order_id', ids={'reload_order_ids': 'order_id', 'reload_customer_ids': 'customer_id'}) }}
),

-- inside one run, the merge needs one row per order: keep its newest event
latest as (
    select *
    from new_events
    qualify row_number() over (partition by order_id order by lsn desc) = 1
),

final as (
    select
        order_id,
        customer_id,
        case when is_delete then null else status end as status,
        is_delete as is_deleted,
        case when is_delete then ingested_at end as deleted_at,
        order_created_at,
        cast(order_created_at as date) as order_date,
        lsn,
        event_id as last_event_id,
        source_ts as last_changed_at,
        _loaded_at
    from latest
)

select {{ reload_select('order_id', keep=['lsn']) }} from final
