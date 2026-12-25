"""统一创建 SparkSession，批处理、流处理和测试都用它。"""
import os
import sys

from pyspark.sql import SparkSession

import config


def get_spark(app: str, kafka: bool = False, ui: bool = True) -> SparkSession:
    # Spark 有时会另外启动 Python 进程，默认用系统的 python3，版本可能和这里的不一样，会报错。所以指定用同一个
    os.environ["PYSPARK_PYTHON"] = sys.executable
    builder = (
        SparkSession.builder.appName(app)
        .master("local[*]")                                     # 用本机的所有 CPU 核
        .config("spark.driver.memory", "2g")
        .config("spark.driver.host", "localhost")
        .config("spark.sql.session.timeZone", "UTC")            # 固定时区，结果不随电脑设置变化
        .config("spark.sql.shuffle.partitions", "8")            # 默认 200，数据小的时候太多反而慢
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")  # 只覆盖这次写到的分区
        .config("spark.ui.enabled", str(ui).lower())            # 网页界面：http://localhost:4040
    )
    if kafka:
        # 读 Kafka 需要额外的包，第一次运行会自动从 Maven 下载
        builder = builder.config(
            "spark.jars.packages",
            f"org.apache.spark:spark-sql-kafka-0-10_2.13:{config.SPARK_VERSION}",
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
