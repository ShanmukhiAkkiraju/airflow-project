with orders as (

    select * from {{ ref('stg_orders') }}

),

items as (

    select
        order_id,
        count(*) as line_item_count,
        sum(quantity) as total_quantity,
        sum(line_total) as order_revenue
    from {{ ref('stg_order_items') }}
    group by order_id

)

select
    o.order_id,
    o.customer_id,
    o.order_date,
    o.status,
    o.channel,
    coalesce(i.line_item_count, 0) as line_item_count,
    coalesce(i.total_quantity, 0) as total_quantity,
    coalesce(i.order_revenue, 0) as order_revenue,
    case when o.status = 'completed' then coalesce(i.order_revenue, 0) else 0 end as completed_revenue
from orders o
left join items i on o.order_id = i.order_id
