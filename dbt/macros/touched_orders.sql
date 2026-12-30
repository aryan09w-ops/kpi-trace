{# Orders with any input newer than what this model has already absorbed.
   Keyed on batch, not event time, so late files and old corrections are never missed. #}
{% macro touched_orders(relations) -%}
order_id in (
    {% for r in relations -%}
    select order_id from {{ r }} where _batch_id > (select coalesce(max(_batch_id), 0) from {{ this }})
    {% if not loop.last %}union {% endif %}
    {%- endfor %}
)
{%- endmacro %}
