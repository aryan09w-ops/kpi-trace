with first_order as (
    select customer_id, date_trunc('month', min(order_date))::date as cohort_month
    from {{ ref('fct_orders') }} group by 1
), activity as (
    select distinct customer_id, date_trunc('month', order_date)::date as active_month
    from {{ ref('fct_orders') }}
), sizes as (select cohort_month, count(*) as cohort_size from first_order group by 1)
select cohort_month, date_diff('month', cohort_month, active_month) as month_number,
       count(*) as customers, any_value(cohort_size) as cohort_size,
       count(*) / any_value(cohort_size) as retention
from activity join first_order using (customer_id) join sizes using (cohort_month)
group by 1, 2
