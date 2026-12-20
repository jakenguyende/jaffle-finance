{{ config(materialized='view', access='private') }}

select
    event_id,
    {{ safe_bigint('kafka_offset') }} as kafka_offset,
    op,
    {{ safe_bigint('lsn') }} as lsn,
    {{ utc_timestamp('source_ts') }} as source_ts,
    {{ utc_timestamp('ingested_at') }} as ingested_at,
    {{ safe_int('id') }} as payment_id,
    {{ safe_int('order_id') }} as order_id,
    nullif(trim(payment_method), '') as payment_method,
    {{ safe_bigint('amount') }} as amount_cents,
    {{ column_or_null(ref('raw_cdc_payments'), 'gateway') }} as gateway,
    nullif(trim(status), '') as status,
    {{ utc_timestamp('created_at') }} as payment_created_at,
    _process_date,
    _source_file,
    _loaded_at,
    -- payments add their own rules: a payment needs its order, a method and a whole number of cents
    {{ cdc_reject_reason([
        {'when': "op != 'd' and " ~ safe_int('order_id') ~ " is null", 'reason': 'order_id missing or not an integer'},
        {'when': "op != 'd' and nullif(trim(payment_method), '') is null", 'reason': 'payment_method missing'},
        {'when': "op != 'd' and " ~ safe_bigint('amount') ~ " is null", 'reason': 'amount not a whole number of cents'}
    ]) }} as reject_reason
from {{ ref('raw_cdc_payments') }} as r
where not exists (
    select 1 from {{ ref('held_batches') }} as h
    where h.table_name = 'cdc_payments' and h.process_date = r._process_date
)
