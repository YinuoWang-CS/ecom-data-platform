-- 商品价格历史（SCD 第 2 类：保留历史的缓慢变化维）
-- 同一个卖家的同一件商品会改价。每次改价新开一行，记录这个价格从什么时候有效到什么时候
with sales as (
    select i.product_id, i.seller_id, i.price, o.purchased_at, i.order_id, i.line_no,
           lag(i.price) over w                                  as previous_price
    from {{ ref('stg_order_items') }} i
    join {{ ref('stg_orders') }} o using (order_id)
    window w as (partition by i.product_id, i.seller_id order by o.purchased_at, i.order_id, i.line_no)
),
changes as (
    -- 只留下「第一次出现」和「价格变了」的时刻
    select product_id, seller_id, price, purchased_at           as valid_from,
           row_number() over (partition by product_id, seller_id order by purchased_at, order_id, line_no) as version
    from sales
    where previous_price is distinct from price
)
select
    product_id, seller_id, version, price, valid_from,
    lead(valid_from) over (partition by product_id, seller_id order by version)         as valid_to,
    lead(valid_from) over (partition by product_id, seller_id order by version) is null as is_current
from changes
