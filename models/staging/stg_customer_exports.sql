-- personal data is encrypted here once; names and phone are dropped because no model needs them
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['customer_id', '_process_date']
) }}

with pii_key as (
    select * from {{ pii_key_relation() }}
    qualify key_version = max(key_version) over ()
),

typed as (
    select
        {{ safe_int('r.id') }} as customer_id,
        {{ pii_encrypt('lower(trim(r.email))') }} as email_encrypted,
        split_part(lower(trim(r.email)), '@', 2) as email_domain,
        try_cast(lower(trim(r.is_test)) as boolean) as is_test,
        {{ utc_timestamp('r.created_at') }} as customer_created_at,
        {{ utc_timestamp('r.updated_at') }} as source_updated_at,
        k.key_version as pii_key_version,
        r._process_date,
        r._loaded_at
    from {{ ref('raw_customer_exports') }} as r
    cross join pii_key as k
    where not exists (
        select 1 from {{ ref('held_batches') }} as h
        where h.table_name = 'customers' and h.process_date = r._process_date
    )
),

final as (
    select
        *,
        -- What counts as a change of the customer.
        md5(coalesce(email_encrypted, '') || '|' || coalesce(cast(is_test as varchar), '')) as row_hash
    from typed
    where customer_id is not null
      and {{ reload_where(['customer_id', '_process_date'], ids={'reload_customer_ids': 'customer_id'}) }}
)

select {{ reload_select(['customer_id', '_process_date']) }} from final
