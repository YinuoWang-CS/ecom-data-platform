-- 订单：一单一行。算出和时间有关的字段，后面的模型直接用
select
    o.order_id,
    c.customer_unique_id                                        as customer_key,    -- customer_id 每单都不同，这个才是「人」
    o.status,
    o.purchased_at,
    o.purchased_at::date                                        as purchase_date,
    o.purchase_month,
    o.shipped_at,
    o.delivered_at,
    o.promised_at::date                                         as promised_date,
    c.state                                                     as customer_state,
    c.zip                                                       as customer_zip,
    extract(epoch from o.delivered_at - o.purchased_at) / 86400 as delivery_days,   -- 从下单到收货几天
    o.delivered_at::date - o.promised_at::date                  as days_vs_promise, -- 负数 = 提前，正数 = 晚到
    o.has_odd_times
from {{ source('raw', 'orders') }} o
join {{ source('raw', 'customers') }} c using (customer_id)
