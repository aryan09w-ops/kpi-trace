-- Flags a driver that is large against revenue AND unusual against its own history.
-- Median and MAD are used because one past incident would inflate a standard deviation.
with history as (
    select now.week_start, now.dimension, now.segment, now.factor, now.contribution,
           median(past.contribution) as typical,
           mad(past.contribution) as spread, count(*) as weeks_seen
    from {{ ref('kpi_drivers') }} now
    join {{ ref('kpi_drivers') }} past
      on past.dimension = now.dimension and past.segment = now.segment and past.factor = now.factor
     and past.week_start < now.week_start
    group by all
)
select
    h.* exclude (weeks_seen),
    (contribution - typical) / nullif(1.4826 * spread, 0) as robust_z,
    contribution / t.previous_revenue as share_of_revenue,
    -- One event echoes through every dimension. The largest single driver is the likely root.
    row_number() over (partition by week_start order by contribution) = 1 as is_primary
from history h join {{ ref('kpi_weekly_total') }} t using (week_start)
where weeks_seen >= {{ var('alert_min_weeks', 5) }}
  and contribution <= -{{ var('alert_min_share', 0.03) }} * t.previous_revenue
  and (contribution - typical) / nullif(1.4826 * spread, 0) <= -{{ var('alert_min_z', 4) }}
