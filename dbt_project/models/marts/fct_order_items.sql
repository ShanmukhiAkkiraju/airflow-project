with items as (

    select * from {{ ref('stg_order_items') }}

),

orders as (

    select * from {{ ref('stg_orders') }}

),

products as (

    select * from {{ ref('stg_products') }}

)

select
    i.order_item_id,
    i.order_id,
    o.customer_id,
    o.order_date,
    o.status as order_status,
    o.channel,
    i.product_id,
    p.category as product_category,
    i.quantity,
    i.unit_price,
    i.line_total
from items i
inner join orders o on i.order_id = o.order_id
left join products p on i.product_id = p.product_id
