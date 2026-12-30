select customer_id from {{ ref('dim_customers') }}
where is_erased and (email_hash is not null or state is not null)
