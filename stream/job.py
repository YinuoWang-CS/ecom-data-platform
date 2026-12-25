"""流处理：读事件 → 去重 → 按小时、按州统计 → 写进 PostgreSQL。

    python -m stream.job --source kafka                 # 一直运行，按 Ctrl+C 停止
    python -m stream.job --source files --once          # 处理完现有文件就停（测试用）
"""
import argparse
import shutil

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import config
from pipeline.spark_session import get_spark

SCHEMA = "event_id STRING, event_type STRING, event_time TIMESTAMP, order_id STRING, state STRING, amount DOUBLE"
WATERMARK = "2 hours"                                   # 最多等迟到的事件 2 小时（怎么选的，见 stream/experiment.py）

DDL = """
CREATE SCHEMA IF NOT EXISTS stream;
CREATE TABLE IF NOT EXISTS stream.sales_hourly (
    window_start timestamp, state text, orders bigint, goods_value numeric(12,2),
    updated_at timestamp DEFAULT now(), PRIMARY KEY (window_start, state));
CREATE TABLE IF NOT EXISTS stream.dead_letters (
    batch_id bigint, raw_text text, seen_at timestamp DEFAULT now());
"""
UPSERT = """
INSERT INTO stream.sales_hourly (window_start, state, orders, goods_value) VALUES (%s, %s, %s, %s)
ON CONFLICT (window_start, state)
DO UPDATE SET orders = EXCLUDED.orders, goods_value = EXCLUDED.goods_value, updated_at = now()
"""


def read_source(spark: SparkSession, source: str) -> DataFrame:
    """两种来源，输出一样：只有一列 text。这样后面的逻辑不用关心数据从哪来。"""
    if source == "kafka":
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", config.KAFKA)
            .option("subscribe", config.TOPIC)
            .option("startingOffsets", "earliest")
            .load()
            .selectExpr("CAST(value AS STRING) AS text")
        )
    return spark.readStream.option("maxFilesPerTrigger", 1).text(str(config.STREAM_IN)).withColumnRenamed("value", "text")


def parse(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """解析 JSON。解析不出来、或者缺少关键字段的，算坏消息。"""
    parsed = raw.withColumn("e", F.from_json("text", SCHEMA))
    ok = F.col("e.event_id").isNotNull() & F.col("e.event_time").isNotNull() & F.col("e.amount").isNotNull()
    return parsed.where(ok).select("e.*"), parsed.where(~ok).select("text")


def hourly_sales(events: DataFrame, watermark: str = WATERMARK) -> DataFrame:
    """核心逻辑：用「事件时间」而不是「到达时间」来统计。"""
    return (
        events
        .withWatermark("event_time", watermark)             # 水位线：比它更晚的事件不再等
        .dropDuplicatesWithinWatermark(["event_id"])        # 同一个编号只算一次
        .groupBy(F.window("event_time", "1 hour"), "state")
        .agg(F.count("*").alias("orders"), F.sum("amount").alias("goods_value"))
        # 时间先转成文字再取出来。否则 Python 会按你电脑的时区换算，在马来西亚会整体偏 8 小时
        .select(F.date_format("window.start", "yyyy-MM-dd HH:mm:ss").alias("window_start"),
                "state", "orders", "goods_value")
    )


def write_sales(df: DataFrame, _batch_id: int) -> None:
    """每一小批结果写进数据库。用 upsert：任务重启后重写同一批，结果也一样（幂等）。"""
    rows = [(r.window_start, r.state, r.orders, round(r.goods_value, 2)) for r in df.collect()]
    if rows:
        with psycopg.connect(**config.PG) as con, con.cursor() as cur:
            cur.executemany(UPSERT, rows)


def write_dead(df: DataFrame, batch_id: int) -> None:
    """坏消息不丢掉，存进死信表，方便以后查原因。先删同一批，避免重启后重复。"""
    rows = [(batch_id, r.text[:2000]) for r in df.collect()]
    with psycopg.connect(**config.PG) as con, con.cursor() as cur:
        cur.execute("DELETE FROM stream.dead_letters WHERE batch_id = %s", (batch_id,))
        cur.executemany("INSERT INTO stream.dead_letters (batch_id, raw_text) VALUES (%s, %s)", rows)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--source", choices=["kafka", "files"], default="kafka")
    p.add_argument("--once", action="store_true", help="处理完现有数据就停")
    p.add_argument("--reset", action="store_true", help="清空进度和结果，从头开始")
    p.add_argument("--watermark", default=WATERMARK)
    a = p.parse_args()

    if a.reset:
        shutil.rmtree(config.CHECKPOINT, ignore_errors=True)
    with psycopg.connect(**config.PG) as con:
        con.execute(DDL)
        if a.reset:
            con.execute("TRUNCATE stream.sales_hourly, stream.dead_letters")

    spark = get_spark("ecom-stream", kafka=a.source == "kafka")
    good, dead = parse(read_source(spark, a.source))
    trigger = {"availableNow": True} if a.once else {"processingTime": "2 seconds"}
    queries = [
        # update 模式：每一批只输出「有变化的」窗口，看板马上能看到，之后来了新事件再更新
        hourly_sales(good, a.watermark).writeStream.outputMode("update").foreachBatch(write_sales)
        .option("checkpointLocation", str(config.CHECKPOINT / "sales")).trigger(**trigger).start(),
        dead.writeStream.outputMode("append").foreachBatch(write_dead)
        .option("checkpointLocation", str(config.CHECKPOINT / "dead")).trigger(**trigger).start(),
    ]
    print("流处理已启动。Spark 界面：http://localhost:4040")
    for q in queries:
        q.awaitTermination()


if __name__ == "__main__":
    main()
