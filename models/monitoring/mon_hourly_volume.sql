-- new records per hour against the usual count for that hour; an hour with nothing where we expect traffic is a gap
with events as (
    select 'cdc_orders' as table_name, source_ts from {{ ref('stg_order_events') }} where op = 'c'
    union all
    select 'cdc_payments', source_ts from {{ ref('stg_payment_events') }} where op = 'c'
),

bounds as (
    select table_name, min(date_trunc('hour', source_ts)) as first_hour, max(date_trunc('hour', source_ts)) as last_hour
    from events
    group by table_name
),

hours as (
    select b.table_name, h.event_hour
    from bounds as b,
        lateral (select unnest(generate_series(b.first_hour, b.last_hour, interval 1 hour)) as event_hour) as h
),

counts as (
    select table_name, date_trunc('hour', source_ts) as event_hour, count(*) as events
    from events
    group by all
),

filled as (
    select h.table_name, h.event_hour, coalesce(c.events, 0) as events
    from hours as h
    left join counts as c using (table_name, event_hour)
),

usual as (
    select table_name, hour(event_hour) as hour_of_day, median(events) as usual_events
    from filled
    group by all
)

select
    f.table_name,
    f.event_hour,
    cast(f.event_hour as date) as event_date,
    f.events,
    u.usual_events,
    f.events = 0 and u.usual_events >= {{ var('gap_min_usual_events', 10) }} as is_gap,
    exists (
        select 1 from {{ ref('known_data_issues') }} as k
        where k.check_name = 'hourly_volume'
          and k.table_name = f.table_name
          and k.order_date = cast(f.event_hour as date)
          and hour(f.event_hour) between k.hour_from and k.hour_to
    ) as is_known_issue
from filled as f
join usual as u on u.table_name = f.table_name and u.hour_of_day = hour(f.event_hour)
