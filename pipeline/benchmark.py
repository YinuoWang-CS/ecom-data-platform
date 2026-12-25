"""性能小实验：用数字回答三个「为什么这样设计」的问题。

    python -m pipeline.benchmark        （大约 2 分钟，结果写进 docs/benchmark.json）

1. 为什么存成 Parquet，不直接用 CSV？
2. 为什么按月分区，不按天？
3. 为什么用 COPY 写数据库，不用 INSERT？
"""
import json
import shutil
import time

import psycopg
from pyspark.sql import functions as F

import config
from pipeline.clean import read_csv
from pipeline.spark_session import get_spark


def timed(fn, times: int = 3) -> float:
    """跑几次，取最快的一次，减少偶然因素。"""
    best = float("inf")
    for _ in range(times):
        start = time.perf_counter()
        fn()
        best = min(best, time.perf_counter() - start)
    return round(best, 2)


def folder(path) -> dict:
    files = list(path.rglob("*.parquet"))
    return {"文件数": len(files), "大小MB": round(sum(f.stat().st_size for f in files) / 1e6, 1)}


def main() -> None:
    spark = get_spark("ecom-benchmark", ui=False)
    tmp = config.ROOT / "data" / "bench"
    shutil.rmtree(tmp, ignore_errors=True)
    result = {}

    # ---------- 实验 1：同一个查询，CSV 和 Parquet 各要多久 ----------
    read_csv(spark, "olist_geolocation_dataset.csv").repartition(4).write.parquet(str(tmp / "geo"))

    def count_by_state(df):
        df.groupBy("geolocation_state").count().collect()

    result["1 CSV 和 Parquet（100 万行，按州计数）"] = {
        "CSV 秒": timed(lambda: count_by_state(read_csv(spark, "olist_geolocation_dataset.csv"))),
        "Parquet 秒": timed(lambda: count_by_state(spark.read.parquet(str(tmp / "geo")))),
        "CSV 大小MB": round((config.RAW / "olist_geolocation_dataset.csv").stat().st_size / 1e6, 1),
        "Parquet": folder(tmp / "geo"),
    }

    # ---------- 实验 2：按天分区和按月分区 ----------
    orders = (
        spark.read.parquet(str(config.CLEAN / "orders"))
        .withColumn("purchase_date", F.to_date("purchased_at")).cache()
    )
    orders.count()                              # 触发一次计算，把数据真正放进内存

    def partition_test(key: str) -> dict:
        path = str(tmp / f"by_{key}")
        write = timed(lambda: orders.repartition(key).write.mode("overwrite").partitionBy(key).parquet(path), 2)
        read = timed(lambda: spark.read.parquet(path).groupBy("status").count().collect())
        return {"写入秒": write, "读取秒": read, **folder(tmp / f"by_{key}")}

    result["2 分区大小（订单表 99,433 行）"] = {
        "按天": partition_test("purchase_date"), "按月": partition_test("purchase_month"),
    }
    spark.stop()

    # ---------- 实验 3：INSERT 和 COPY 写 5 万行 ----------
    with psycopg.connect(**config.PG) as con, con.cursor() as cur:
        rows = cur.execute("SELECT order_id, line_no, price FROM raw.order_items LIMIT 50000").fetchall()
        cur.execute("CREATE TEMP TABLE bench (order_id text, line_no int, price numeric(10,2))")

        def one_by_one():
            for r in rows:
                cur.execute("INSERT INTO bench VALUES (%s, %s, %s)", r)

        def with_copy():
            with cur.copy("COPY bench FROM STDIN") as copy:
                for r in rows:
                    copy.write_row(r)

        result["3 写入 5 万行到 PostgreSQL"] = {"逐行 INSERT 秒": timed(one_by_one, 1), "COPY 秒": timed(with_copy)}

    shutil.rmtree(tmp, ignore_errors=True)
    (config.ROOT / "docs").mkdir(exist_ok=True)
    (config.ROOT / "docs" / "benchmark.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
