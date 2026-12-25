{{ config(
    materialized='materialized_view',
    enable_refresh=true,
    refresh_interval_minutes=90,
    cluster_by=['status'],
    labels={'component': 'adbc_integration', 'coverage': 'materialized_view_refresh'}
) }}

{#
  Rebuilt unchanged. dbt refreshes the view, instead of altering or replacing it, only if the
  configuration that it reads back through the driver is the same, including the refresh interval as
  the Go duration 1h30m0s. There is no max_staleness: dbt compares its text with BigQuery's spelling
  of the interval, and would alter the view on every run.
#}
select
    status,
    count(*) as order_count
from {{ ref('fct_orders') }}
group by status
