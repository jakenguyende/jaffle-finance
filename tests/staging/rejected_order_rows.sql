-- rows staging skips are kept by dbt in a failures table, with the reason and the load date to reload
{{ config(store_failures=true, severity='error', warn_if='>0', error_if='>100') }}

select event_id, order_id, lsn, op, reject_reason, _process_date, _loaded_at, _source_file
from {{ ref('base_order_events') }}
where reject_reason is not null
  and _loaded_at >= current_timestamp at time zone 'UTC' - interval '{{ var("reject_check_days", 7) }} days'
