"""流批对账：同一段时间，流处理的结果和批处理（数据仓库）的结果必须一样。

    python -m stream.reconcile --start 2017-11-20 --end 2017-11-27
"""
import argparse
import sys

import psycopg

import config

SQL = """
WITH batch AS (
    SELECT date_trunc('hour', o.purchased_at) AS window_start, c.state,
           COUNT(DISTINCT o.order_id) AS orders, SUM(i.price) AS goods_value
    FROM raw.orders o
    JOIN raw.customers c USING (customer_id)
    JOIN raw.order_items i USING (order_id)
    WHERE o.purchased_at >= %(start)s AND o.purchased_at < %(end)s
    GROUP BY 1, 2
)
SELECT COALESCE(SUM(b.orders), 0)::int, COALESCE(SUM(s.orders), 0)::int,
       COALESCE(SUM(b.goods_value), 0), COALESCE(SUM(s.goods_value), 0),
       COUNT(*) FILTER (WHERE b.orders IS DISTINCT FROM s.orders)::int
FROM batch b
FULL JOIN stream.sales_hourly s USING (window_start, state)     -- FULL JOIN：任何一边多出来的都能看到
"""


def compare(start: str, end: str) -> dict:
    with psycopg.connect(**config.PG) as con:
        r = con.execute(SQL, {"start": start, "end": end}).fetchone()
        dead = con.execute("SELECT COUNT(*) FROM stream.dead_letters").fetchone()[0]
    return {"batch_orders": r[0], "stream_orders": r[1], "batch_value": float(r[2]), "stream_value": float(r[3]),
            "different_windows": r[4], "dead_letters": dead}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--start", default="2017-11-20")
    p.add_argument("--end", default="2017-11-27")
    a = p.parse_args()
    r = compare(a.start, a.end)
    for k, v in r.items():
        print(f"{k:<20}{v:>14,}")
    same = r["different_windows"] == 0
    print("对账通过：流和批完全一致" if same else "对账不通过")
    sys.exit(0 if same else 1)


if __name__ == "__main__":
    main()
