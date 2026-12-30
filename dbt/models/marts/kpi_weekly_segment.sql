-- Weekly building blocks for attribution, one row per segment of each dimension.
-- Only full, mature weeks: young orders look like lost revenue until they are delivered.
with weeks as (
    select d.week_start from {{ ref('kpi_daily') }} k join {{ ref('dim_dates') }} d using (date)
    group by 1 having count(distinct date) = 7 and bool_and(is_mature)
), o as (
    select *, cast(date_trunc('week', order_date) as date) as week_start from {{ ref('fct_orders') }}
), traffic as (
    select cast(date_trunc('week', date) as date) as week_start, channel, sum(sessions) as sessions
    from {{ ref('stg_marketing_daily') }} group by 1, 2
), unioned as (
    select week_start, 'channel' as dimension, channel as segment, max(t.sessions)::double as sessions,
           count(*)::double as volume, sum(booked_revenue)::double as booked, sum(realised_revenue)::double as realised
    from o join traffic t using (week_start, channel) group by all
    union all
    select week_start, 'state', state, null, count(*), sum(booked_revenue), sum(realised_revenue)
    from o group by all
    union all
    select cast(date_trunc('week', order_date) as date), 'category', category, null, sum(qty),
           sum(booked_revenue), sum(case when status = 'delivered' then booked_revenue else 0 end)
    from {{ ref('fct_order_items') }} group by all
)
select * from unioned where week_start in (select week_start from weeks)
