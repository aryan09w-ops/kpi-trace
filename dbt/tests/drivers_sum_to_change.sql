-- Every dimension must explain the whole change in revenue, to the rupee.
select d.week_start, d.dimension, sum(d.contribution) as explained, any_value(t.change) as actual
from {{ ref('kpi_drivers') }} d join {{ ref('kpi_weekly_total') }} t using (week_start)
group by 1, 2
having abs(sum(d.contribution) - any_value(t.change)) > 1
