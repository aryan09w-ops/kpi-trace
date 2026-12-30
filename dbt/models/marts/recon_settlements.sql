-- Did the gateway and couriers pay us what each order was worth?
with horizon as (select max(settled_on) as as_of from {{ ref('stg_settlements') }}),
paid as (
    select order_id, count(*) as payouts, sum(amount) as paid
    from {{ ref('stg_settlements') }} where kind = 'payment' group by 1
), expected as (
    select order_id, order_date, payment_mode, courier, gross_value as expected,
        case when payment_mode = 'prepaid' then order_date + 2
             else cast(delivered_at as date) + 7 end as due_on
    from {{ ref('fct_orders') }}
    where status <> 'cancelled' and (payment_mode = 'prepaid' or delivered_at is not null)
)
select
    e.*, coalesce(p.paid, 0) as paid, coalesce(p.payouts, 0) as payouts,
    case
        when p.order_id is null and e.due_on + 2 >= h.as_of then 'pending'
        when p.order_id is null then 'missing'
        when p.payouts > 1 and p.paid > e.expected + 1 then 'duplicate'
        when p.paid < e.expected - 1 then 'short_paid'
        else 'matched'
    end as recon_status,
    e.expected - coalesce(p.paid, 0) as gap
from expected e cross join horizon h left join paid p using (order_id)
