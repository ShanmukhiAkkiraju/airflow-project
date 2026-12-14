select
    customer_id,
    full_name,
    email,
    city,
    state,
    signup_date
from {{ ref('stg_customers') }}
