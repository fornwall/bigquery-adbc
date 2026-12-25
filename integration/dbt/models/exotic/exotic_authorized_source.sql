{{ config(materialized='table', schema='authorized_source') }}

{# In a second dataset, which exotic_authorized_view needs dataset authorization to read. #}
select
    order_date,
    order_total
from {{ ref('fct_orders') }}
