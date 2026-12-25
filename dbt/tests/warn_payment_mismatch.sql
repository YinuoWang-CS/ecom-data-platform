-- 付款金额应该等于商品 + 运费。差 1 元以上的先警告，不让整个任务失败
{{ config(severity='warn') }}
select order_id, goods_value + freight_value as should_pay, paid_value
from {{ ref('fct_orders') }}
where items > 0 and paid_value is not null
  and abs(goods_value + freight_value - paid_value) > 1
