with source as (

    select * from {{ source('clean', 'products') }}

)

select
    product_id,
    product_name,
    category,
    cast(unit_price as decimal(12, 2)) as unit_price,
    cast(cost as decimal(12, 2)) as cost,
    cast(unit_price - coalesce(cost, 0) as decimal(12, 2)) as gross_margin
from source
