-- 对账：事实表的订单数、商品总额，必须和原始层完全一样。返回任何一行就算失败
with a as (select count(*) as n from {{ source('raw', 'orders') }}),
     b as (select count(*) as n, sum(goods_value) as v from {{ ref('fct_orders') }}),
     c as (select sum(price) as v from {{ source('raw', 'order_items') }})
select a.n as raw_orders, b.n as fact_orders, c.v as raw_value, b.v as fact_value
from a, b, c
where a.n <> b.n or c.v <> b.v
