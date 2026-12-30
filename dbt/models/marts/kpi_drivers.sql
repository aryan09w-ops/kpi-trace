-- Why did realised revenue move week on week?
--   channel:          revenue = traffic x conversion x basket value x realisation
--   state, category:  revenue = volume x basket value x realisation
-- Each factor's share comes from an LMDI decomposition, so drivers always sum to the real change.
with weeks as (
    select distinct week_start from {{ ref('kpi_weekly_segment') }}
), spine as (  -- keep a segment that vanishes for a week, otherwise its loss is invisible
    select week_start, dimension, segment
    from weeks cross join (select distinct dimension, segment from {{ ref('kpi_weekly_segment') }})
), filled as (  -- a tiny floor keeps logs defined; the terms still cancel exactly
    select
        week_start, dimension, segment,
        case when dimension = 'channel' then greatest(coalesce(sessions, 0), 1e-6) end as s,
        greatest(coalesce(volume, 0), 1e-6) as v,
        greatest(coalesce(booked, 0), 1e-6) as b,
        greatest(coalesce(realised, 0), 1e-6) as r
    from spine left join {{ ref('kpi_weekly_segment') }} using (week_start, dimension, segment)
), pairs as (
    select *, lag(s) over w as s0, lag(v) over w as v0, lag(b) over w as b0, lag(r) over w as r0
    from filled
    window w as (partition by dimension, segment order by week_start)
), weighted as (
    select *, {{ log_mean('r', 'r0') }} as l from pairs where r0 is not null
), long as (
    select week_start, dimension, segment, 'traffic' as factor, l * ln(s / s0) as contribution
    from weighted where dimension = 'channel'
    union all
    select week_start, dimension, segment, 'conversion', l * ln((v / s) / (v0 / s0))
    from weighted where dimension = 'channel'
    union all
    select week_start, dimension, segment, 'volume', l * ln(v / v0)
    from weighted where dimension <> 'channel'
    union all
    select week_start, dimension, segment, 'basket_value', l * ln((b / v) / (b0 / v0)) from weighted
    union all
    select week_start, dimension, segment, 'realisation', l * ln((r / b) / (r0 / b0)) from weighted
)
select *, row_number() over (partition by week_start, dimension order by contribution) as drop_rank
from long
