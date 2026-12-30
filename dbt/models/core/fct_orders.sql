{{ config(materialized='incremental', unique_key='order_id', incremental_strategy='delete+insert') }}
-- One row per order, combining store, courier and payment gateway.
with orders as (
    select * from {{ ref('stg_orders') }}
    where not is_deleted
    {% if is_incremental() %}
      and {{ touched_orders([ref('stg_orders'), ref('fct_order_items'), ref('stg_shipment_events'), ref('stg_settlements')]) }}
    {% endif %}
), items as (
    select order_id, sum(qty) as units, sum(gross_value) as gross_value,
           sum(booked_revenue) as booked_revenue, sum(cogs) as cogs, max(_batch_id) as _batch_id
    from {{ ref('fct_order_items') }} group by 1
), shipments as (
    select order_id, max(courier) as courier, sum(freight) as freight,
           max(event_at) filter (where event = 'delivered') as delivered_at, max(_batch_id) as _batch_id
    from {{ ref('stg_shipment_events') }} group by 1
), payments as (
    select order_id, sum(fee) as gateway_fee, max(_batch_id) as _batch_id
    from {{ ref('stg_settlements') }} group by 1
), joined as (
    select
        o.order_id, o.customer_id, o.order_ts, cast(o.order_ts as date) as order_date,
        o.channel, o.state, o.payment_mode, o.status, s.courier, s.delivered_at,
        i.units, i.gross_value, i.booked_revenue,
        -- Revenue counts only when the goods are delivered and kept.
        case when o.status = 'delivered' then i.booked_revenue else 0 end as realised_revenue,
        case when o.status = 'delivered' then i.cogs else 0 end as realised_cogs,
        coalesce(s.freight, 0)::decimal(12, 2) as freight,
        coalesce(p.gateway_fee, 0)::decimal(12, 2) as gateway_fee,
        greatest(o._batch_id, i._batch_id, coalesce(s._batch_id, 0), coalesce(p._batch_id, 0)) as _batch_id
    from orders o
    join items i using (order_id)
    left join shipments s using (order_id)
    left join payments p using (order_id)
)
select *,
    cast(realised_revenue - realised_cogs - freight - gateway_fee as decimal(12, 2)) as margin_before_ads
from joined
