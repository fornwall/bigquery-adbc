{% snapshot exotic_snapshot_schema_change %}

{{ config(
    unique_key='customer_id',
    strategy='timestamp',
    updated_at='updated_at',
    tags=['snapshot']
) }}

select * from {{ ref('exotic_snapshot_source') }}

{% endsnapshot %}
