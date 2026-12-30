{# Latest state per key from the change stream. A deleted row keeps its key and is flagged. #}
{% macro cdc_current(table_name, columns) -%}
select
    {% for name, type in columns.items() -%}
    cast(payload ->> '$.{{ name }}' as {{ type }}) as {{ name }},
    {% endfor -%}
    op = 'd' as is_deleted,
    _batch_id
from {{ source('raw', 'cdc_events') }}
where table_name = '{{ table_name }}'
qualify row_number() over (partition by pk order by seq desc) = 1
{%- endmacro %}
