-- one place types the raw text and names the reject reason; staging and the reject test both read it
{{ config(materialized='view', access='private') }}

select
    event_id,
    {{ safe_bigint('kafka_offset') }} as kafka_offset,
    op,
    {{ safe_bigint('lsn') }} as lsn,
    {{ utc_timestamp('source_ts') }} as source_ts,
    {{ utc_timestamp('ingested_at') }} as ingested_at,
    {{ safe_int('id') }} as order_id,
    {{ safe_int('user_id') }} as customer_id,
    nullif(trim(status), '') as status,
    {{ utc_timestamp('created_at') }} as order_created_at,
    _process_date,
    _source_file,
    _loaded_at,
    {{ cdc_reject_reason([
        {'when': "op != 'd' and " ~ safe_int('user_id') ~ " is null", 'reason': 'user_id missing or not an integer'}
    ]) }} as reject_reason
from {{ ref('raw_cdc_orders') }} as r
-- a batch listed in held_batches stays out of every model until it is fixed
where not exists (
    select 1 from {{ ref('held_batches') }} as h
    where h.table_name = 'cdc_orders' and h.process_date = r._process_date
)
