"""批处理第 2 步：Parquet → PostgreSQL 的 raw 层。

两个要点：
1. 用 COPY 批量写入，比一行一行 INSERT 快很多（实测见 docs/benchmark.json）
2. 幂等：先删掉这几个月的旧数据，再写新的，两步放在同一个事务里。
   中途失败会全部撤销，不会出现「旧的删了、新的没写进去」
"""
import argparse
import io

import psycopg
import pyarrow.csv as pacsv
import pyarrow.dataset as ds

import config

MONEY = "numeric(10,2)"
# 表结构写死在这里：来源的列变了会立刻报错，而不是悄悄写进奇怪的数据
# 格式：表名 -> (主键, {列名: 类型})
DIMS = {
    "customers": ("customer_id", {"customer_id": "text", "customer_unique_id": "text", "zip": "text",
                                  "city": "text", "state": "text"}),
    "sellers": ("seller_id", {"seller_id": "text", "zip": "text", "city": "text", "state": "text"}),
    "products": ("product_id", {"product_id": "text", "category": "text", "weight_g": "int", "volume_cm3": "int",
                                "description_length": "int", "photos": "int"}),
    "zips": ("zip", {"zip": "text", "lat": "double precision", "lng": "double precision", "points": "bigint"}),
}
FACTS = {
    "orders": ("order_id", {"order_id": "text", "customer_id": "text", "status": "text", "purchased_at": "timestamp",
                            "approved_at": "timestamp", "shipped_at": "timestamp", "delivered_at": "timestamp",
                            "promised_at": "timestamp", "has_odd_times": "boolean", "purchase_month": "text"}),
    "order_items": ("order_id, line_no", {"order_id": "text", "line_no": "int", "product_id": "text",
                                          "seller_id": "text", "ship_by": "timestamp", "price": MONEY,
                                          "freight": MONEY, "purchase_month": "text"}),
    "payments": ("order_id, payment_no", {"order_id": "text", "payment_no": "int", "method": "text",
                                          "installments": "int", "amount": MONEY, "purchase_month": "text"}),
    "reviews": ("order_id", {"order_id": "text", "review_id": "text", "score": "int", "asked_at": "timestamp",
                             "answered_at": "timestamp", "comment_length": "int", "purchase_month": "text"}),
}


def create_table(cur: psycopg.Cursor, name: str, key: str, cols: dict) -> None:
    body = ", ".join(f"{c} {t}" for c, t in cols.items())
    cur.execute(f"CREATE TABLE IF NOT EXISTS raw.{name} ({body}, PRIMARY KEY ({key}))")


def copy_rows(cur: psycopg.Cursor, name: str, cols: list[str], data) -> int:
    """把 Arrow 表转成 CSV 文字流，用 COPY 一次写进数据库。"""
    buffer = io.BytesIO()
    pacsv.write_csv(data, buffer, pacsv.WriteOptions(include_header=False))
    with cur.copy(f"COPY raw.{name} ({', '.join(cols)}) FROM STDIN WITH (FORMAT csv)") as copy:
        copy.write(buffer.getvalue())
    return data.num_rows


def load(cur: psycopg.Cursor, start: str, end: str) -> dict[str, int]:
    cur.execute("CREATE SCHEMA IF NOT EXISTS raw")
    rows = {}
    for name, (key, cols) in DIMS.items():                      # 维度：整张换新
        create_table(cur, name, key, cols)
        cur.execute(f"TRUNCATE raw.{name}")
        rows[name] = copy_rows(cur, name, list(cols), ds.dataset(config.CLEAN / name).to_table(columns=list(cols)))
    month = ds.field("purchase_month")
    for name, (key, cols) in FACTS.items():                     # 事实：只换这几个月
        create_table(cur, name, key, cols)
        cur.execute(f"DELETE FROM raw.{name} WHERE purchase_month BETWEEN %s AND %s", (start, end))
        source = ds.dataset(config.CLEAN / name, partitioning="hive")
        data = source.to_table(columns=list(cols), filter=(month >= start) & (month <= end))
        rows[name] = copy_rows(cur, name, list(cols), data)
    return rows


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--start", default="2016-09")
    p.add_argument("--end", default="2018-10")
    a = p.parse_args()
    # with 正常结束时自动提交，出错时自动回滚
    with psycopg.connect(**config.PG) as con, con.cursor() as cur:
        for name, n in load(cur, a.start, a.end).items():
            print(f"raw.{name:<16}{n:>10,} 行")


if __name__ == "__main__":
    main()
