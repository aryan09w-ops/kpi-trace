-- SCD type 2 rebuilt from the change stream, so history is exact even after a missed run.
-- (dbt snapshots only see the state at the moment they run.)
with versions as (
    select
        pk as product_id,
        payload ->> '$.name' as product_name,
        payload ->> '$.category' as category,
        cast(payload ->> '$.price' as decimal(12, 2)) as list_price,
        cast(payload ->> '$.unit_cost' as decimal(12, 2)) as unit_cost,
        committed_at as valid_from,
        seq
    from {{ source('raw', 'cdc_events') }}
    where table_name = 'products' and op <> 'd'
)
select
    seq as product_key,
    product_id, product_name, category, list_price, unit_cost, valid_from,
    coalesce(lead(valid_from) over w, timestamp '9999-12-31') as valid_to,
    lead(valid_from) over w is null as is_current
from versions
window w as (partition by product_id order by seq)
