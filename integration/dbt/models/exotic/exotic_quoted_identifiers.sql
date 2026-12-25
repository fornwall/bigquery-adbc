{{ config(
    alias='select',
    materialized='table',
    persist_docs={'relation': true, 'columns': true}
) }}

{# A keyword as the name of the table and of a column, and BigQuery's flexible column names. #}
select
    1 as `order`,
    'mixed case' as `Mixed Case`,
    'hyphen' as `dash-name`,
    '東京' as `名前-列`
