with source as (

    select * from {{ source('clean', 'customers') }}

)

select
    customer_id,
    first_name,
    last_name,
    concat(coalesce(first_name, ''), ' ', coalesce(last_name, '')) as full_name,
    email,
    city,
    state,
    signup_date
from source
