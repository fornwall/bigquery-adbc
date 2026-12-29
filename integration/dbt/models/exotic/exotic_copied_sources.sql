{{ config(materialized='copy') }}

{# dbt copies both tables, which have the same columns, with one job and does not run this SQL. #}
select * from {{ ref('exotic_dynamic_overwrite') }}
union all
select * from {{ ref('exotic_copied_partitions') }}
