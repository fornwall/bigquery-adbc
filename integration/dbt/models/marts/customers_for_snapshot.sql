{{ config(materialized='table', tags=['snapshot']) }}

{# The second wave changes a row, and adds a row and a column. #}
{% if var('snapshot_wave', 1) | int == 1 %}
select 1 as customer_id, 'Alice Andersson' as customer_name, timestamp '2026-02-01 00:00:00' as updated_at
union all
select 2, 'Bob Berg', timestamp '2026-02-01 00:00:00'
{% else %}
select 1 as customer_id, 'Alice Andersson' as customer_name, timestamp '2026-02-01 00:00:00' as updated_at, 'added' as note
union all
select 2, 'Robert Berg', timestamp '2026-02-02 00:00:00', 'added'
union all
select 3, 'Carol Chen', timestamp '2026-02-02 00:00:00', 'added'
{% endif %}
