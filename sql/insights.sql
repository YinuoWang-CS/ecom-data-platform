-- 业务问题。每条查询的 name 就是输出文件名，由 pipeline/report.py 运行

-- name: late_vs_score
-- 晚到几天，评分会掉多少？
SELECT CASE
           WHEN days_vs_promise <= -11 THEN '1 提前 11 天以上'
           WHEN days_vs_promise <= -6  THEN '2 提前 6–10 天'
           WHEN days_vs_promise <= -1  THEN '3 提前 1–5 天'
           WHEN days_vs_promise = 0    THEN '4 当天'
           WHEN days_vs_promise <= 3   THEN '5 晚 1–3 天'
           WHEN days_vs_promise <= 7   THEN '6 晚 4–7 天'
           WHEN days_vs_promise <= 14  THEN '7 晚 8–14 天'
           ELSE '8 晚 15 天以上'
       END                                              AS bucket,
       COUNT(*)                                         AS orders,
       ROUND(AVG(review_score), 2)                      AS avg_score,
       ROUND(AVG((review_score <= 2)::int), 4)          AS bad_review_rate
FROM marts.fct_orders
WHERE status = 'delivered'
GROUP BY 1
ORDER BY 1;

-- name: late_share_of_bad_reviews
-- 晚到的订单占多少？差评里有多少来自晚到的订单？
SELECT ROUND(AVG(is_late::int), 4)                                                 AS late_order_share,
       ROUND(SUM((is_late AND review_score <= 2)::int)::numeric
             / SUM((review_score <= 2)::int), 4)                                   AS late_share_of_bad_reviews,
       ROUND(AVG(review_score) FILTER (WHERE is_late), 2)                          AS score_late,
       ROUND(AVG(review_score) FILTER (WHERE NOT is_late), 2)                      AS score_on_time
FROM marts.fct_orders
WHERE status = 'delivered';

-- name: monthly_late_rate
-- 每个月的晚到率。只看订单多的月份
SELECT purchase_month, COUNT(*) AS orders, ROUND(AVG(is_late::int), 4) AS late_rate,
       ROUND(AVG(review_score), 2) AS avg_score
FROM marts.fct_orders
WHERE status = 'delivered' AND purchase_month BETWEEN '2017-01' AND '2018-08'
GROUP BY 1
ORDER BY 1;

-- name: state_late_rate
-- 哪些州最容易晚到？距离是不是原因？
SELECT customer_state, COUNT(*) AS orders,
       ROUND(AVG(is_late::int), 4)                                                 AS late_rate,
       ROUND(percentile_cont(0.5) WITHIN GROUP (ORDER BY delivery_days)::numeric, 1) AS median_days,
       ROUND(percentile_cont(0.5) WITHIN GROUP (ORDER BY distance_km)::numeric)    AS median_km,
       ROUND(AVG(review_score), 2)                                                 AS avg_score
FROM marts.fct_orders
WHERE status = 'delivered'
GROUP BY 1
HAVING COUNT(*) >= 300                      -- 订单太少的州，比例不可靠
ORDER BY late_rate DESC;

-- name: who_is_late
-- 晚到的责任在谁？卖家发货晚，还是物流慢？
SELECT CASE WHEN seller_shipped_late THEN '卖家发货晚' ELSE '卖家准时发货' END        AS seller,
       COUNT(*)                                                                    AS orders,
       SUM(is_late::int)                                                           AS late_orders,
       ROUND(AVG(is_late::int), 4)                                                 AS late_rate,
       ROUND(SUM(is_late::int)::numeric / SUM(SUM(is_late::int)) OVER (), 4)       AS share_of_late
FROM marts.fct_orders
WHERE status = 'delivered' AND seller_shipped_late IS NOT NULL
GROUP BY 1
ORDER BY 1;

-- name: sellers_to_coach
-- 应该先辅导哪些卖家？销售额前 10%，但发货晚的比例明显偏高
SELECT seller_id, seller_state, orders, goods_value, ship_late_rate, late_rate, avg_score
FROM marts.mart_seller_scorecard
WHERE sales_decile = 1 AND orders >= 50 AND ship_late_rate >= 0.2
ORDER BY goods_value DESC;

-- name: price_changes
-- 卖家多久改一次价？
SELECT COUNT(DISTINCT (product_id, seller_id))                                     AS listings,
       COUNT(DISTINCT (product_id, seller_id)) FILTER (WHERE version > 1)          AS listings_with_change,
       MAX(version)                                                                AS most_versions
FROM marts.dim_product_price;

-- name: overview
SELECT COUNT(*) AS orders, SUM(goods_value) AS goods_value, COUNT(DISTINCT customer_key) AS customers,
       ROUND(AVG(review_score), 2) AS avg_score,
       (SELECT ROUND(AVG(is_repeat::int), 4) FROM marts.dim_customer) AS repeat_rate
FROM marts.fct_orders;
