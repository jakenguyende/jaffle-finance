-- deploy check on the test data: build it from scratch (scripts/run_all.sh) and run this before a production deploy; off on the production target
{{ config(enabled=target.name != 'prod') }}
-- To add a record: one line in seeds/known_record_states.csv; a blank expected value is not checked. The test passes when the result is empty.
-- today's records: payments whose older pending lands after their success, and order 253 whose older update lands after its delete
with known as (
    select * from {{ ref('known_record_states') }}
),

actual as (
    select 'payments' as table_name, payment_id as record_id, status, is_deleted from {{ ref('payments') }}
    union all
    select 'orders', order_id, status, is_deleted from {{ ref('orders') }}
)

select
    k.table_name,
    k.record_id,
    k.expected_status,
    a.status as actual_status,
    k.expected_deleted,
    a.is_deleted as actual_deleted,
    k.note
from known as k
left join actual as a
    on a.table_name = k.table_name and a.record_id = k.record_id
where a.record_id is null
   or (k.expected_status is not null and a.status is distinct from k.expected_status)
   or (k.expected_deleted is not null and a.is_deleted is distinct from k.expected_deleted)
