-- one landing day per batch; a rerun of a day replaces that day, so it never duplicates
{{ config(
    materialized='incremental',
    incremental_strategy='microbatch',
    event_time='_process_date',
    batch_size='day',
    begin='2018-04-09',
    lookback=1
) }}

select
    * exclude (filename, process_date),
    process_date as _process_date,
    -- The path inside the landing folder, the same wherever the folder is mounted.
    regexp_extract(filename, '[^/]+/process_date=[^/]+/[^/]+$') as _source_file,
    -- The only clock in the project: when the row reached the warehouse (UTC).
    current_timestamp at time zone 'UTC' as _loaded_at
from {{ source('landing', 'cdc_payments') }}
