select
    product_id,
    product_name,
    category,
    unit_price,
    cost,
    gross_margin
from {{ ref('stg_products') }}
