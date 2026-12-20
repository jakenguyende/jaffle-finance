{{ config(materialized='view') }}

-- Current version of each customer, always in step with the history.
select
    customer_id,
    email_encrypted,
    email_domain,
    is_test,
    is_deleted,
    valid_from as current_since,
    _loaded_at
from {{ ref('customers_history') }}
where is_current
