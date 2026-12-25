-- 付款：一单可能分几次、用几种方式付，合成一行
select
    order_id,
    sum(amount)                                                 as paid_value,
    max(installments)                                           as installments,
    (array_agg(method order by amount desc, payment_no))[1]     as main_method      -- 金额最大的付款方式
from {{ source('raw', 'payments') }}
group by order_id
