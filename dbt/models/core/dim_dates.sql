select
    cast(d as date) as date,
    cast(date_trunc('week', d) as date) as week_start,
    cast(date_trunc('month', d) as date) as month_start,
    dayname(d) as day_name,
    isodow(d) >= 6 as is_weekend,
    'FY' || right(cast(year(d + interval 9 month) as varchar), 2)
        || '-Q' || quarter(d - interval 3 month) as fiscal_quarter  -- Indian FY, April to March
from generate_series(timestamp '2026-04-01', timestamp '2028-03-31', interval 1 day) as t(d)
