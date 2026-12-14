select
    order_date,
    status,
    count(distinct order_id) as orders,
    sum(line_item_count) as line_items,
    sum(order_revenue) as revenue
from {{ ref('fct_orders') }}
group by order_date, status
