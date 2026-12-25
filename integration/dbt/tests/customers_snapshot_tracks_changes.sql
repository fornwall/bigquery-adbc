-- dbt finds the column that the second wave adds by reading the columns back.
with expected as (
    select 1 as customer_id, 'Alice Andersson' as customer_name, cast(null as string) as note,
           timestamp '2026-02-01 00:00:00' as valid_from, cast(null as timestamp) as valid_to
    union all
    select 2, 'Bob Berg', null, timestamp '2026-02-01 00:00:00', timestamp '2026-02-02 00:00:00'
    union all
    select 2, 'Robert Berg', 'added', timestamp '2026-02-02 00:00:00', null
    union all
    select 3, 'Carol Chen', 'added', timestamp '2026-02-02 00:00:00', null
), actual as (
    select customer_id, customer_name, note, dbt_valid_from as valid_from, dbt_valid_to as valid_to
    from {{ ref('customers_snapshot') }}
)

select 'missing' as problem, *
from (select * from expected except distinct select * from actual)
union all
select 'unexpected' as problem, *
from (select * from actual except distinct select * from expected)
