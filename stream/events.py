"""把历史订单变成一串「事件」，用来模拟真实的实时数据。

真实数据太干净了，所以按固定比例故意加入 3 种问题，用来检验流处理的可靠性：
- 重复：同一个事件发两次（网络重试时很常见）
- 迟到：事件晚了几十分钟才到（手机断网后重新连上）
- 坏掉：不是合法的 JSON（上游程序有 bug）
"""
import json
import random
from datetime import datetime, timedelta

import psycopg

import config

DUPLICATE_RATE = 0.02
LATE_RATE = 0.03
BROKEN_RATE = 0.005
MAX_LATE_MINUTES = 90                       # 最多晚 90 分钟

QUERY = """
    SELECT o.order_id, o.purchased_at, c.state, SUM(i.price)::float AS amount
    FROM raw.orders o
    JOIN raw.customers c USING (customer_id)
    JOIN raw.order_items i USING (order_id)
    WHERE o.purchased_at >= %s AND o.purchased_at < %s
    GROUP BY 1, 2, 3
    ORDER BY o.purchased_at, o.order_id
"""


def clean_events(start: str, end: str) -> list[dict]:
    """从数据仓库取出这段时间的订单，一单一个「下单」事件。"""
    with psycopg.connect(**config.PG) as con:
        rows = con.execute(QUERY, (start, end)).fetchall()
    return [
        {
            "event_id": f"{order_id}:placed",               # 事件的唯一编号，去重靠它
            "event_type": "order_placed",
            "event_time": at.strftime("%Y-%m-%dT%H:%M:%S"),
            "order_id": order_id, "state": state, "amount": round(amount, 2),
        }
        for order_id, at, state, amount in rows
    ]


def add_problems(events: list[dict], seed: int = 42) -> list[tuple[datetime, str, str]]:
    """返回 [(到达时间, 键, 内容)]，按到达时间排序。到达时间 ≠ 事件时间。"""
    rng = random.Random(seed)
    out = []
    for e in events:
        at = datetime.fromisoformat(e["event_time"])
        text = json.dumps(e)
        arrive = at
        if rng.random() < LATE_RATE:
            arrive = at + timedelta(minutes=rng.randint(10, MAX_LATE_MINUTES))
        out.append((arrive, e["order_id"], text))
        if rng.random() < DUPLICATE_RATE:                   # 重复：过几秒又来一次
            out.append((arrive + timedelta(seconds=rng.randint(1, 60)), e["order_id"], text))
        if rng.random() < BROKEN_RATE:                      # 坏掉：只有半截，JSON 解析不了
            out.append((arrive, e["order_id"], text[: len(text) // 2]))
    return sorted(out, key=lambda x: (x[0], x[1], len(x[2])))
