-- 物流月报：每个月、每个州一行。只看已经送达的订单
select
    purchase_month,
    customer_state,
    count(*)                                                    as delivered_orders,
    sum(is_late::int)                                           as late_orders,
    round(avg(is_late::int), 4)                                 as late_rate,
    round(percentile_cont(0.5) within group (order by delivery_days)::numeric, 1) as median_days,
    round(avg(review_score), 2)                                 as avg_score,
    round(avg((review_score <= 2)::int), 4)                     as bad_review_rate
from {{ ref('fct_orders') }}
where status = 'delivered'
group by purchase_month, customer_state
