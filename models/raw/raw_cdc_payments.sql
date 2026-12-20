-- one landing day per batch; a rerun of a day replaces that day, so it never duplicates
{{ config(
    materialized='incremental',
    incremental_strategy='microbatch',
    event_time='_process_date',
    batch_size='day',
    begin='2018-04-09',
    lookback=1
) }}

{{ landing_select('cdc_payments') }}
