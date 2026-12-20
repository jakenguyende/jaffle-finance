-- one row per customer version; new versions are inserted, an old version only gets its end date
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='customer_version_key',
    merge_update_columns=['valid_to', 'is_current', '_loaded_at']
) }}

-- only exports newer than the last one stored; an older export read again cannot rewrite history
with new_exports as (
    select *
    from {{ ref('stg_customer_exports') }}
    {% if is_incremental() %}
    where _loaded_at > (select coalesce(max(_loaded_at), timestamp '1900-01-01') from {{ this }})
      and _process_date > (select coalesce(max(_process_date), date '1900-01-01') from {{ this }})
    {% endif %}
),

export_list as (
    select _process_date, max(_loaded_at) as _loaded_at
    from new_exports
    group by _process_date
),

known_customers as (
    select customer_id from new_exports
    {% if is_incremental() %}
    union
    select customer_id from {{ this }}
    {% endif %}
),

-- each customer in each new export; a customer missing from an export is a delete
states as (
    select
        c.customer_id,
        x._process_date,
        x._loaded_at,
        e.customer_id is null as is_deleted,
        coalesce(e.row_hash, 'deleted') as row_hash,
        e.email_encrypted,
        e.email_domain,
        e.is_test,
        e.customer_created_at,
        e.source_updated_at,
        1 as source_order
    from known_customers as c
    cross join export_list as x
    left join new_exports as e
        on e.customer_id = c.customer_id and e._process_date = x._process_date
),

{% if is_incremental() %}
open_versions as (
    select *
    from {{ this }}
    where is_current
),
{% endif %}

-- the stored open version goes first, so a change is found against what we already have
sequence as (
    select
        customer_id, _process_date, _loaded_at, is_deleted, row_hash, email_encrypted, email_domain, is_test,
        customer_created_at, source_updated_at, source_order,
        case when is_deleted then cast(_process_date as timestamp) else source_updated_at end as state_time
    from states
    {% if is_incremental() %}
    union all
    select
        customer_id, _process_date, _loaded_at, is_deleted, row_hash, email_encrypted, email_domain, is_test,
        null, null, 0,
        valid_from
    from open_versions
    {% endif %}
),

compared as (
    select
        *,
        lag(row_hash) over w as previous_hash,
        lag(is_test) over w as previous_is_test,
        lag(state_time) over w as previous_time
    from sequence
    window w as (partition by customer_id order by source_order, _process_date)
),

-- a version starts at the source updated_at, not at the export date, because the export runs late
new_versions as (
    select
        customer_id,
        is_deleted,
        row_hash,
        email_encrypted,
        email_domain,
        -- A delete keeps the last known test flag, so a test customer's orders stay out of revenue.
        case when is_deleted then previous_is_test else is_test end as is_test,
        case
            when previous_hash is null then customer_created_at
            when not is_deleted and source_updated_at > previous_time then source_updated_at
            -- A delete, a return after a delete, or a change without a newer updated_at: the export date.
            else cast(_process_date as timestamp)
        end as valid_from,
        _process_date,
        _loaded_at
    from compared
    where source_order = 1
      and (previous_hash is null or previous_hash != row_hash)
      and not (is_deleted and previous_hash is null)
),

stored_open as (
    {% if is_incremental() %}
    select
        customer_version_key, customer_id, is_deleted, row_hash, email_encrypted, email_domain, is_test,
        valid_from, _process_date, _loaded_at
    from open_versions
    where customer_id in (select customer_id from new_versions)
    {% else %}
    -- first build: nothing stored yet, so an empty set with the same columns keeps the union below valid
    select
        cast(null as varchar) as customer_version_key, cast(null as integer) as customer_id, cast(null as boolean) as is_deleted,
        cast(null as varchar) as row_hash, cast(null as varchar) as email_encrypted, cast(null as varchar) as email_domain,
        cast(null as boolean) as is_test, cast(null as timestamp) as valid_from, cast(null as date) as _process_date,
        cast(null as timestamp) as _loaded_at
    where false
    {% endif %}
),

all_versions as (
    select
        md5(cast(customer_id as varchar) || '|' || cast(valid_from as varchar)) as customer_version_key,
        customer_id, is_deleted, row_hash, email_encrypted, email_domain, is_test,
        valid_from, _process_date, _loaded_at
    from new_versions
    union all
    select * from stored_open
),

final as (
    select
        customer_version_key,
        customer_id,
        email_encrypted,
        email_domain,
        is_test,
        is_deleted,
        valid_from,
        lead(valid_from) over (partition by customer_id order by valid_from) as valid_to,
        lead(valid_from) over (partition by customer_id order by valid_from) is null as is_current,
        row_hash,
        _process_date,
        max(_loaded_at) over (partition by customer_id) as _loaded_at
    from all_versions
)

select * from final
