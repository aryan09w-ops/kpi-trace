{{ config(materialized='incremental', unique_key='order_item_id', incremental_strategy='delete+insert') }}
select
    i.order_item_id, i.order_id, p.product_key, i.product_id, p.category,
    cast(o.order_ts as date) as order_date,
    o.status, i.qty,
    cast(i.qty * i.unit_price - i.discount as decimal(12, 2)) as gross_value,
    round((i.qty * i.unit_price - i.discount) / (1 + i.gst_rate), 2)::decimal(12, 2) as booked_revenue,
    cast(i.qty * p.unit_cost as decimal(12, 2)) as cogs,  -- cost on the day of the order
    greatest(i._batch_id, o._batch_id) as _batch_id
from {{ ref('stg_order_items') }} i
join {{ ref('stg_orders') }} o using (order_id)
left join {{ ref('dim_products') }} p
    on i.product_id = p.product_id and o.order_ts >= p.valid_from and o.order_ts < p.valid_to
where not i.is_deleted and not o.is_deleted
{% if is_incremental() %}
  and {{ touched_orders([ref('stg_orders'), ref('stg_order_items')]) }}
{% endif %}
