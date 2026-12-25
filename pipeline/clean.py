"""批处理第 1 步：CSV → 清洗 → Parquet。

用法：
    python -m pipeline.clean                                # 全部月份
    python -m pipeline.clean --start 2018-08 --end 2018-08  # 只处理某几个月下单的订单

同一个月可以重复运行，结果不会变，也不会多出重复数据（幂等）。
"""
import argparse
import shutil

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import config
from pipeline import transforms as T
from pipeline.spark_session import get_spark


def read_csv(spark: SparkSession, name: str) -> DataFrame:
    """全部当文字读进来，再自己转类型。评论里有换行和引号，所以要设置 multiLine 和 escape。"""
    return (
        spark.read.option("header", True).option("multiLine", True).option("escape", '"')
        .csv(str(config.RAW / name))
    )


def write_dim(df: DataFrame, name: str) -> int:
    """维度表比较小，每次整张覆盖。coalesce(1)：合成一个文件，避免很多小文件。"""
    path = str(config.CLEAN / name)
    df.coalesce(1).write.mode("overwrite").parquet(path)
    return df.sparkSession.read.parquet(path).count()


def write_fact(df: DataFrame, name: str) -> None:
    """事实表按「下单月份」分区，只覆盖这次处理的月份，其他月份不动。

    为什么不按天分区：每天平均只有 160 单，按天会切出几千个几 KB 的小文件，读起来反而慢。
    """
    (
        df.repartition("purchase_month")                        # 同一个月的数据放到一起，每个月一个文件
        .write.mode("overwrite").partitionBy("purchase_month")
        .parquet(str(config.CLEAN / name))
    )


def clean_dims(spark: SparkSession) -> dict:
    """维度：客户、卖家、商品、邮编坐标。"""
    names = read_csv(spark, "product_category_name_translation.csv")
    return {
        "customers": write_dim(read_csv(spark, "olist_customers_dataset.csv").select(
            "customer_id", "customer_unique_id", T.zip5("customer_zip_code_prefix").alias("zip"),
            F.col("customer_city").alias("city"), F.col("customer_state").alias("state")), "customers"),
        "sellers": write_dim(read_csv(spark, "olist_sellers_dataset.csv").select(
            "seller_id", T.zip5("seller_zip_code_prefix").alias("zip"),
            F.col("seller_city").alias("city"), F.col("seller_state").alias("state")), "sellers"),
        "products": write_dim(T.clean_products(read_csv(spark, "olist_products_dataset.csv"), names), "products"),
        "zips": write_dim(T.zip_centers(read_csv(spark, "olist_geolocation_dataset.csv")), "zips"),
    }


def clean_facts(spark: SparkSession, start: str, end: str) -> dict:
    """事实：订单、订单明细、付款、评价。"""
    in_range = F.col("purchase_month").between(start, end)
    orders = (
        T.clean_orders(read_csv(spark, "olist_orders_dataset.csv"))
        .where(in_range | F.col("purchase_month").isNull())     # 没有下单时间的也要进来，才能被隔离
        .cache()                                                # 后面要用好几次，先放进内存
    )
    good, bad = T.split_bad(orders)
    write_fact(good, "orders")
    bad.coalesce(1).write.mode("overwrite").json(str(config.BAD / f"orders_{start}_{end}"))
    stats = {"orders_in": orders.count(), "orders": good.count(), "orders_bad": bad.count(),
             "orders_odd_times": good.where("has_odd_times").count()}

    items = read_csv(spark, "olist_order_items_dataset.csv").select(
        "order_id", F.expr("CAST(order_item_id AS INT)").alias("line_no"), "product_id", "seller_id",
        F.try_to_timestamp("shipping_limit_date", F.lit(T.TIME_FORMAT)).alias("ship_by"),   # 卖家最晚发货时间
        F.expr("CAST(price AS DECIMAL(10,2))").alias("price"),  # 金额用 DECIMAL，不用浮点数
        F.expr("CAST(freight_value AS DECIMAL(10,2))").alias("freight"))
    payments = read_csv(spark, "olist_order_payments_dataset.csv").select(
        "order_id", F.expr("CAST(payment_sequential AS INT)").alias("payment_no"),
        F.col("payment_type").alias("method"), F.expr("CAST(payment_installments AS INT)").alias("installments"),
        F.expr("CAST(payment_value AS DECIMAL(10,2))").alias("amount"))
    reviews = T.latest_review(read_csv(spark, "olist_order_reviews_dataset.csv"))

    key = good.select("order_id", "purchase_month")
    for name, df in {"order_items": items, "payments": payments, "reviews": reviews}.items():
        write_fact(df.join(key, "order_id"), name)              # 内连接：找不到合格订单的明细不要
        stats[name] = spark.read.parquet(str(config.CLEAN / name)).where(in_range).count()
    orders.unpersist()
    return stats


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--start", default="2016-09", help="从哪个月开始，例如 2018-08")
    p.add_argument("--end", default="2018-10", help="到哪个月结束（包含）")
    p.add_argument("--reset", action="store_true", help="先清空清洗层，从头再来")
    a = p.parse_args()
    if a.reset:
        shutil.rmtree(config.CLEAN, ignore_errors=True)
        shutil.rmtree(config.BAD, ignore_errors=True)
    config.CLEAN.mkdir(parents=True, exist_ok=True)
    spark = get_spark("ecom-clean")
    for k, v in {**clean_dims(spark), **clean_facts(spark, a.start, a.end)}.items():
        print(f"{k:<20}{v:>10,}")
    spark.stop()


if __name__ == "__main__":
    main()
