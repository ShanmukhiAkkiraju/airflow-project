with source as (

    select * from {{ source('clean', 'orders') }}

)

select
    order_id,
    customer_id,
    order_date,
    status,
    channel
from source
