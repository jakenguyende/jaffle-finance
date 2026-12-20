{{ config(
    materialized='incremental',
    contract={'enforced': var('reload_columns', []) | length == 0},
    incremental_strategy='merge',
    unique_key='payment_id',
    merge_update_condition='DBT_INTERNAL_SOURCE.lsn >= DBT_INTERNAL_DEST.lsn'
) }}

with new_events as (
    select *
    from {{ ref('stg_payment_events') }}
    where {{ reload_where('payment_id', ids={'reload_payment_ids': 'payment_id', 'reload_order_ids': 'order_id'}) }}
),

latest as (
    select *
    from new_events
    qualify row_number() over (partition by payment_id order by lsn desc) = 1
),

final as (
    select
        payment_id,
        order_id,
        payment_method,
        amount_cents,
        gateway,
        case when is_delete then null else status end as status,
        is_delete as is_deleted,
        case when is_delete then ingested_at end as deleted_at,
        payment_created_at,
        cast(payment_created_at as date) as payment_date,
        lsn,
        event_id as last_event_id,
        source_ts as last_changed_at,
        _loaded_at
    from latest
)

select {{ reload_select('payment_id', keep=['lsn']) }} from final
