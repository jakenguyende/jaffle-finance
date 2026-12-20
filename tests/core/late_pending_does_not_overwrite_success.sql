-- template for known-record checks: build a dev warehouse from scratch from the files of records whose end state you know, and run this before a production deploy
-- To add a record: one more select that returns it when it is in the wrong state; the test passes when the result is empty.
-- real records: payment 1187's older pending lands after its success; order 253's older update lands after its delete
select payment_id as id, 'payment should be success' as problem from {{ ref('payments') }}
where payment_id in (1187, 1206, 1305, 1482, 1925) and status != 'success'
union all
select order_id, 'order should stay deleted' from {{ ref('orders') }}
where order_id = 253 and not is_deleted
