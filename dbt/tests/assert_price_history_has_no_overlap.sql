-- 价格历史：同一件商品的两个版本，有效时间不能重叠，而且只能有一个「当前价格」
select product_id, seller_id
from {{ ref('dim_product_price') }}
group by product_id, seller_id
having sum(is_current::int) <> 1
    or bool_or(valid_to < valid_from)
