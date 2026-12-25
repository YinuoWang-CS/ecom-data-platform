-- 客户维度：一个人一行（不是一单一行）
select
    customer_key,
    min(purchased_at)                                           as first_order_at,
    max(purchased_at)                                           as last_order_at,
    count(*)                                                    as orders,
    count(*) > 1                                                as is_repeat,
    (array_agg(customer_state order by purchased_at desc))[1]   as current_state    -- 最近一次下单时所在的州
from {{ ref('stg_orders') }}
group by customer_key
