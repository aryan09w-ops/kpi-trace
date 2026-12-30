-- No order may be lost or invented between the change stream and the fact tables.
with src as (
    select count(*) as orders,
        (select sum(qty * unit_price - discount) from {{ ref('stg_order_items') }} where not is_deleted) as gross
    from {{ ref('stg_orders') }} where not is_deleted
), fct as (select count(*) as orders, sum(gross_value) as gross from {{ ref('fct_orders') }}),
daily as (select sum(orders) as orders, sum(booked_revenue) as booked from {{ ref('kpi_daily') }})
select * from src, fct, daily
where src.orders <> fct.orders or src.gross <> fct.gross or daily.orders <> fct.orders
