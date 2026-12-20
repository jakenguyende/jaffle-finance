-- we dedupe on (id, lsn); a change that carries two event ids means the pipeline mints new ids for resends
select 'orders' as table_name, order_id as id, lsn, count(distinct event_id) as event_ids
from {{ ref('base_order_events') }}
where reject_reason is null
group by order_id, lsn
having count(distinct event_id) > 1
union all
select 'payments', payment_id, lsn, count(distinct event_id)
from {{ ref('base_payment_events') }}
where reject_reason is null
group by payment_id, lsn
having count(distinct event_id) > 1
