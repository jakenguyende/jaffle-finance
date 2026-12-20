-- the only place an email is shown in clear; grant this schema and the key to the few who need it
{{ config(materialized='view') }}

with pii_key as (
    select * from {{ pii_key_relation() }}
    qualify key_version = max(key_version) over ()
)

select
    c.customer_id,
    {{ pii_decrypt('c.email_encrypted') }} as email,
    c.email_domain,
    c.is_test
from {{ ref('customers') }} as c
cross join pii_key as k
