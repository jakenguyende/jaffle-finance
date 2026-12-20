-- real records: payment 1187's older pending lands after its success; order 253's older update lands after its delete
select payment_id as id, 'payment should be success' as problem from {{ ref('payments') }}
where payment_id in (1187, 1206, 1305, 1482, 1925) and status != 'success'
union all
select order_id, 'order should stay deleted' from {{ ref('orders') }}
where order_id = 253 and not is_deleted
