{# Distance in kilometers from the port entrance to a row's position. #}
{% macro km_from_port(table) -%}
    haversine(33.72, -118.22, {{ table }}.lat, {{ table }}.lon)
{%- endmacro %}
