-- a cut export would mark missing customers as deleted; it stops the build before customer history
with counts as (
    select _process_date, count(*) as row_count
    from {{ ref('stg_customer_exports') }}
    group by _process_date
),

compared as (
    select *, lag(row_count) over (order by _process_date) as previous_count
    from counts
)

select * from compared where row_count < 0.95 * previous_count
