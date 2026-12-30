{# The newest value of a column that is not empty, for use with GROUP BY. #}
{% macro latest_known(column) -%}
    max_by({{ column }}, case when {{ column }} is not null then event_time end)
{%- endmacro %}
