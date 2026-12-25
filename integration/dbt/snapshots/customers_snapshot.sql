{% snapshot customers_snapshot %}

{{ config(
    unique_key='customer_id',
    strategy='timestamp',
    updated_at='updated_at',
    tags=['snapshot']
) }}

select * from {{ ref('customers_for_snapshot') }}

{% endsnapshot %}
