-- Additive measures only. Ratios (AOV, ROAS, RTO rate) are derived at read time so they
-- stay correct at any roll-up.
with firsts as (
    select customer_id, min(order_id) as first_order_id from {{ ref('fct_orders') }} group by 1
), orders as (
    select
        order_date as date, channel,
        count(*) as orders,
        count(*) filter (where o.order_id = f.first_order_id) as new_customers,
        count(*) filter (where status in ('delivered', 'returned', 'rto')) as completed_orders,
        count(*) filter (where status = 'rto') as rto_orders,
        count(*) filter (where status = 'returned') as returned_orders,
        sum(booked_revenue) as booked_revenue, sum(realised_revenue) as realised_revenue,
        sum(realised_cogs) as cogs, sum(freight) as freight, sum(gateway_fee) as gateway_fee,
        sum(margin_before_ads) as margin_before_ads
    from {{ ref('fct_orders') }} o join firsts f using (customer_id)
    group by 1, 2
), horizon as (select max(order_date) as as_of from {{ ref('fct_orders') }})
select
    date, channel, m.sessions, m.ad_spend,
    o.* exclude (date, channel),
    coalesce(o.margin_before_ads, 0) - m.ad_spend as contribution_margin,
    -- An order takes up to 14 days to be delivered and possibly returned.
    date <= horizon.as_of - {{ var('maturity_days', 15) }} as is_mature
from {{ ref('stg_marketing_daily') }} m
left join orders o using (date, channel)
cross join horizon
