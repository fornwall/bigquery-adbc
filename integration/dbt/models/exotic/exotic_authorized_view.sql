{{ config(
    materialized='view',
    grant_access_to=[
      {'project': target.database, 'dataset': target.schema ~ '_authorized_source'}
    ],
    persist_docs={'columns': true}
) }}

{#
  dbt grants the access again after every build, which must not add a second entry. CREATE OR REPLACE
  VIEW drops the column descriptions, so every build also has to patch them back.
#}
select
    order_date,
    count(*) as order_count,
    sum(order_total) as booked_revenue
from {{ ref('exotic_authorized_source') }}
group by order_date
