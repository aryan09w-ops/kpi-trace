{# Log-mean Divisia weight. Splits the change of a product of factors into additive parts
   that sum exactly to the change, with no leftover term. #}
{% macro log_mean(now, before) -%}
case when {{ now }} = {{ before }} then {{ now }}
     else ({{ now }} - {{ before }}) / ln({{ now }} / {{ before }}) end
{%- endmacro %}
