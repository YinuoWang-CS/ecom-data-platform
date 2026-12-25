"""清洗规则。每个函数都是「输入一张表、输出一张表」，不读写文件，方便单独测试。"""
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

TIME_FORMAT = "yyyy-MM-dd HH:mm:ss"
ORDER_TIMES = {
    # 原始列名: 新列名
    "order_purchase_timestamp": "purchased_at",
    "order_approved_at": "approved_at",
    "order_delivered_carrier_date": "shipped_at",
    "order_delivered_customer_date": "delivered_at",
    "order_estimated_delivery_date": "promised_at",
}


def zip5(name: str) -> Column:
    """邮编统一补成 5 位。

    坐标表里写的是 "01037"，客户表和卖家表里却是 "1037"：开头的 0 在某次导出时被当成数字丢掉了。
    不补的话，24% 的客户找不到坐标，而且几乎全在圣保罗州，距离分析会严重偏差。
    """
    return F.lpad(F.trim(name), 5, "0")


def clean_orders(raw: DataFrame) -> DataFrame:
    """文字转时间，去重，加上分区用的月份，并给不合格的行写上原因。"""
    df = raw.select("order_id", "customer_id", F.col("order_status").alias("status"), *ORDER_TIMES)
    for old, new in ORDER_TIMES.items():
        # try_to_timestamp：格式不对时返回空值，而不是让整个任务失败
        df = df.withColumn(new, F.try_to_timestamp(F.col(old), F.lit(TIME_FORMAT))).drop(old)

    # 同一个订单出现多次时只留一行
    df = df.dropDuplicates(["order_id"])

    # 硬性规则：违反的行不能进入数据仓库
    reason = (
        F.when(F.col("order_id").isNull() | F.col("customer_id").isNull(), "缺少订单号或客户号")
        .when(F.col("purchased_at").isNull(), "缺少下单时间")
        .when(F.col("delivered_at") < F.col("purchased_at"), "送达早于下单")
        .when((F.col("status") == "delivered") & F.col("delivered_at").isNull(), "状态是已送达，但没有送达时间")
    )
    # 软性规则：时间顺序有点怪，但不影响主要指标，放行并做标记
    odd_order = (
        (F.col("shipped_at") < F.col("approved_at")) | (F.col("delivered_at") < F.col("shipped_at"))
    )
    return (
        df.withColumn("bad_reason", reason)
        .withColumn("has_odd_times", F.coalesce(odd_order, F.lit(False)))
        .withColumn("purchase_month", F.date_format("purchased_at", "yyyy-MM"))
    )


def split_bad(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """按 bad_reason 分成两张表：合格的、要隔离的。"""
    good = df.where(F.col("bad_reason").isNull()).drop("bad_reason")
    bad = df.where(F.col("bad_reason").isNotNull())
    return good, bad


def latest_review(raw: DataFrame) -> DataFrame:
    """每个订单只留最后一次评价。有 547 个订单评价了不止一次。"""
    df = raw.select(
        "review_id", "order_id",
        F.expr("try_cast(review_score AS INT)").alias("score"),
        F.try_to_timestamp("review_creation_date", F.lit(TIME_FORMAT)).alias("asked_at"),
        F.try_to_timestamp("review_answer_timestamp", F.lit(TIME_FORMAT)).alias("answered_at"),
        F.length(F.trim("review_comment_message")).alias("comment_length"),
    ).where(F.col("score").between(1, 5))
    # 窗口函数：按订单分组，按回答时间从新到旧排名，只要第 1 名
    w = Window.partitionBy("order_id").orderBy(F.col("answered_at").desc(), F.col("review_id"))
    return df.withColumn("n", F.row_number().over(w)).where("n = 1").drop("n")


def zip_centers(raw: DataFrame) -> DataFrame:
    """100 万行坐标 → 每个邮编一行。

    同一个邮编有很多坐标，其中有 42 个落在巴西以外，明显是错的。
    先去掉国外的点，再取中位数。中位数不怕少数极端值，平均值会被带偏。
    """
    inside = raw.select(
        zip5("geolocation_zip_code_prefix").alias("zip"),
        F.expr("try_cast(geolocation_lat AS DOUBLE)").alias("lat"),
        F.expr("try_cast(geolocation_lng AS DOUBLE)").alias("lng"),
    ).where(F.col("lat").between(-33.8, 5.3) & F.col("lng").between(-74.0, -34.7))
    return inside.groupBy("zip").agg(
        F.percentile_approx("lat", 0.5).alias("lat"),
        F.percentile_approx("lng", 0.5).alias("lng"),
        F.count("*").alias("points"),
    )


def clean_products(raw: DataFrame, names: DataFrame) -> DataFrame:
    """把葡萄牙语品类名翻译成英语；没有品类的写成 unknown；重量和体积转成数字。"""
    return (
        raw.join(F.broadcast(names), "product_category_name", "left")   # 小表广播，不用洗牌
        .select(
            "product_id",
            F.coalesce("product_category_name_english", "product_category_name", F.lit("unknown")).alias("category"),
            F.expr("try_cast(product_weight_g AS INT)").alias("weight_g"),
            F.expr("try_cast(product_length_cm AS INT) * try_cast(product_height_cm AS INT)"
                   " * try_cast(product_width_cm AS INT)").alias("volume_cm3"),
            # 原始列名拼错了（lenght），改名时顺便修正
            F.expr("try_cast(product_description_lenght AS INT)").alias("description_length"),
            F.expr("try_cast(product_photos_qty AS INT)").alias("photos"),
        )
    )
