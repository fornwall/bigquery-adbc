{{ config(
    materialized='table',
    partition_by={'field': 'order_date', 'data_type': 'date'},
    cluster_by=['status', 'customer_id'],
    labels={'component': 'adbc_integration', 'materialization': 'table'}
) }}

select
    order_id,
    customer_id,
    ordered_at,
    date(ordered_at) as order_date,
    status,
    shipping_amount + sum(quantity * unit_price - discount_amount) as order_total,
    array_agg(struct(sku as sku, quantity as quantity) order by line_number) as line_items
from {{ ref('orders') }}
inner join {{ ref('order_items') }} using (order_id)
group by order_id, customer_id, ordered_at, status, shipping_amount
