{# Describes a table outside any materialization. The runner reads the description back. #}
{% macro describe_fct_orders(description) %}
  {% if execute %}
    {% do adapter.update_table_description(target.database, target.schema, 'fct_orders', description) %}
  {% endif %}
{% endmacro %}
