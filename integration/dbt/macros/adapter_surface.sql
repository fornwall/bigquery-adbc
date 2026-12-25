{# Reads results in a macro, as packages do, and raises on any mismatch. #}
{% macro assert_adapter_surface() %}
  {% if execute %}
    {#
      200,000 rows do not fit in the driver's first page, so it reads them through Storage Read, whose
      single stream keeps their order.
    #}
    {% set result = run_query(
      "select n, if(mod(n, 997) = 0, cast(null as string), concat('row-', cast(n as string))) "
      ~ "as label from unnest(generate_array(1, 200000)) as n order by n"
    ) %}
    {% if result.rows | length != 200000 %}
      {% do exceptions.raise_compiler_error('expected 200000 rows, got ' ~ result.rows | length) %}
    {% endif %}
    {% for row in result.rows %}
      {% if row[0] | int != loop.index %}
        {% do exceptions.raise_compiler_error('row ' ~ loop.index ~ ' has the number ' ~ row[0]) %}
      {% endif %}
    {% endfor %}
    {% if result.rows[996][1] is not none
          or result.rows[997][1] != 'row-998'
          or result.rows[199999][1] != 'row-200000' %}
      {% do exceptions.raise_compiler_error('the result lost null or string values') %}
    {% endif %}

    {% set empty_result = run_query(
      "select 1 as row_id, [struct(1 as item_id, 'note' as note)] as items from unnest([1]) where false"
    ) %}
    {% set empty_names = empty_result.columns | map(attribute='name') | list %}
    {% if empty_result.rows | length != 0 or empty_names != ['row_id', 'items'] %}
      {% do exceptions.raise_compiler_error(
          'an empty result lost its columns: ' ~ empty_names | join(', ')) %}
    {% endif %}

    {% do log('adapter surface checks passed', info=true) %}
  {% endif %}
{% endmacro %}
