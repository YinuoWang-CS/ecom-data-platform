-- 订单事实表：一单一行，是看板最常用的表
-- incremental：第一次建整张表，以后只重算指定月份，不用每次从头算
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='purchase_month'
) }}

with items as (
    select
        order_id,
        count(*)                                                as items,
        count(distinct seller_id)                               as sellers,
        sum(price)                                              as goods_value,
        sum(freight)                                            as freight_value,
        max(ship_by)                                            as ship_by,
        max(distance_km)                                        as distance_km,
        (array_agg(category order by price desc, line_no))[1]   as main_category    -- 最贵的那件商品的品类
    from {{ ref('stg_order_items') }}
    {% if is_incremental() %} where purchase_month between '{{ var("start") }}' and '{{ var("end") }}' {% endif %}
    group by order_id
)
select
    o.order_id,
    o.customer_key,
    o.status,
    o.purchased_at,
    o.purchase_date,
    o.purchase_month,
    o.customer_state,
    o.delivered_at,
    o.promised_date,
    round(o.delivery_days, 2)                                   as delivery_days,
    o.days_vs_promise,
    case when o.status = 'delivered' then o.days_vs_promise > 0 end as is_late,
    case when o.status = 'delivered' then o.shipped_at > i.ship_by end as seller_shipped_late,
    coalesce(i.items, 0)                                        as items,
    coalesce(i.sellers, 0)                                      as sellers,
    coalesce(i.goods_value, 0)                                  as goods_value,
    coalesce(i.freight_value, 0)                                as freight_value,
    p.paid_value,
    p.main_method,
    p.installments,
    i.main_category,
    i.distance_km,
    r.score                                                     as review_score,
    o.has_odd_times
from {{ ref('stg_orders') }} o
left join items i using (order_id)                              -- 有些取消的订单没有明细，要保留
left join {{ ref('stg_payments') }} p using (order_id)
left join {{ source('raw', 'reviews') }} r using (order_id)
{% if is_incremental() %} where o.purchase_month between '{{ var("start") }}' and '{{ var("end") }}' {% endif %}
