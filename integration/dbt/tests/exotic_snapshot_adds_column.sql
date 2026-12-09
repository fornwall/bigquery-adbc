{{ config(tags=['snapshot', 'snapshot_final']) }}

-- The second snapshot wave adds customer_note, which dbt finds by reading the columns back.
select customer_id
from {{ ref('exotic_snapshot_schema_change') }}
where dbt_valid_to is null
  and customer_note is null
