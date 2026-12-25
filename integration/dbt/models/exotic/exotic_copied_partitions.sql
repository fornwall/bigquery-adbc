{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={
      'field': 'order_date',
      'data_type': 'date',
      'copy_partitions': true
    },
    partitions=[
      "date '2026-01-10'",
      "date '2026-01-11'"
    ],
    tags=['incremental'],
    job_execution_timeout_seconds=900
) }}

{#
  dbt replaces each listed partition with a copy job. The partition 2026-01-12 is not listed and must
  keep the rows of the first wave. The runner requires the copy jobs to carry this model's timeout,
  which overrides the profile's 300 seconds.
#}
select
    order_date,
    count(*) as order_count,
    sum(order_total) as booked_revenue,
    cast({{ var('incremental_wave', 1) }} as int64) as load_wave
from {{ ref('fct_orders') }}
group by order_date
