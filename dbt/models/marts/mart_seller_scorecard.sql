-- 卖家评分卡：一个卖家一行，用来找出需要辅导的卖家
with seller_orders as (
    -- 一单可能有同一个卖家的几件商品，先去重，否则迟到会被重复计算
    select distinct i.seller_id, i.seller_state, f.order_id, f.is_late, f.seller_shipped_late, f.review_score, f.status
    from {{ ref('stg_order_items') }} i
    join {{ ref('fct_orders') }} f using (order_id)
    where f.sellers = 1                                         -- 只看单一卖家的订单，责任才分得清
),
sales as (
    select seller_id, sum(price) as goods_value from {{ ref('stg_order_items') }} group by seller_id
)
select
    s.seller_id,
    s.seller_state,
    count(*)                                                    as orders,
    max(sales.goods_value)                                      as goods_value,
    round(avg(s.is_late::int), 4)                               as late_rate,
    round(avg(s.seller_shipped_late::int), 4)                   as ship_late_rate,
    round(avg(s.review_score), 2)                               as avg_score,
    round(avg((s.review_score <= 2)::int), 4)                   as bad_review_rate,
    ntile(10) over (order by max(sales.goods_value) desc)       as sales_decile     -- 1 = 销售额最高的 10%
from seller_orders s
join sales using (seller_id)
group by s.seller_id, s.seller_state
