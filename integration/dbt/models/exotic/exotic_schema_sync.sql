{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='order_id',
    on_schema_change='sync_all_columns',
    tags=['incremental']
) }}

{# The second wave replaces a column with a nested one, which dbt finds by reading the columns back. #}
select
    order_id,
    {% if var('incremental_wave', 1) | int == 1 %}
    'removed by sync_all_columns' as retired_column
    {% else %}
    struct(status as status, order_total as amount) as current_details
    {% endif %}
from {{ ref('fct_orders') }}
