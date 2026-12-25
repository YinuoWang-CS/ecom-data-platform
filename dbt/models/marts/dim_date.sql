-- 日期维度：从第一天到最后一天，一天一行
select
    d::date                                                     as date_day,
    to_char(d, 'YYYY-MM')                                       as year_month,
    extract(isodow from d)::int                                 as weekday,         -- 1 = 星期一
    extract(isodow from d) >= 6                                 as is_weekend
from generate_series(
    (select min(purchase_date) from {{ ref('stg_orders') }}),
    (select max(purchase_date) from {{ ref('stg_orders') }}),
    interval '1 day'
) as d
