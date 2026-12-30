-- Contact fields arrive already hashed. Erased customers keep only a key, so facts still join.
select
    customer_id,
    case when not is_deleted then email end as email_hash,
    case when not is_deleted then state end as state,
    case when not is_deleted then created_at end as created_at,
    is_deleted as is_erased
from {{ ref('stg_customers') }}
