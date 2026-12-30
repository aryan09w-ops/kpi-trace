-- Raw keeps every version the API ever returned. Restated spend wins by batch.
with spend as (
    select * from {{ source('raw', 'ad_spend') }}
    qualify row_number() over (partition by date, channel order by _batch_id desc) = 1
), sessions as (
    select * from {{ source('raw', 'sessions') }}
    qualify row_number() over (partition by date, channel order by _batch_id desc) = 1
)
select date, channel, sessions.sessions, coalesce(spend.spend, 0) as ad_spend
from sessions left join spend using (date, channel)
