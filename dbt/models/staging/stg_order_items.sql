-- 订单明细：一件商品一行，带上品类和直线运输距离
select
    i.order_id,
    i.line_no,
    i.product_id,
    i.seller_id,
    i.ship_by,
    i.price,
    i.freight,
    i.purchase_month,
    p.category,
    s.state                                                     as seller_state,
    round({{ haversine_km('zs.lat', 'zs.lng', 'zc.lat', 'zc.lng') }}::numeric, 1) as distance_km
from {{ source('raw', 'order_items') }} i
join {{ source('raw', 'products') }} p using (product_id)
join {{ source('raw', 'sellers') }} s using (seller_id)
join {{ source('raw', 'orders') }} o using (order_id)
join {{ source('raw', 'customers') }} c using (customer_id)
left join {{ source('raw', 'zips') }} zs on zs.zip = s.zip      -- 少数邮编没有坐标，用 left join 保留
left join {{ source('raw', 'zips') }} zc on zc.zip = c.zip
