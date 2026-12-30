select
    week_start, sum(realised) as realised_revenue,
    lag(sum(realised)) over (order by week_start) as previous_revenue,
    sum(realised) - lag(sum(realised)) over (order by week_start) as change
from {{ ref('kpi_weekly_segment') }}
where dimension = 'state'
group by 1
