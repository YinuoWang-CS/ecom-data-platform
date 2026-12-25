"""所有设置都在这里。密码从环境变量读，没有设置时用本地开发的默认值。"""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent

# ===== 数据湖的三层文件夹 =====
RAW = ROOT / "data" / "raw"                 # 原始层：下载来的 CSV，永远不修改
CLEAN = ROOT / "data" / "clean"             # 清洗层：Parquet，按月分区
BAD = ROOT / "data" / "quarantine"          # 隔离区：不合格的数据放这里，不丢掉，方便追查
STREAM_IN = ROOT / "data" / "stream_in"     # 不用 Kafka 时，事件先写成文件放这里
CHECKPOINT = ROOT / "data" / "checkpoint"   # 流处理的进度记录
TABLEAU = ROOT / "tableau" / "data"         # 给 Tableau 用的表

# ===== 数据来源：Olist 官方 GitHub 仓库 =====
SOURCE_URL = "https://raw.githubusercontent.com/olist/work-at-olist-data/master/datasets/"
SOURCE_FILES = {
    # 文件名: 应该有多少行（下载后核对）
    "olist_customers_dataset.csv": 99_441,
    "olist_geolocation_dataset.csv": 1_000_163,
    "olist_order_items_dataset.csv": 112_650,
    "olist_order_payments_dataset.csv": 103_886,
    "olist_order_reviews_dataset.csv": 99_224,
    "olist_orders_dataset.csv": 99_441,
    "olist_products_dataset.csv": 32_951,
    "olist_sellers_dataset.csv": 3_095,
    "product_category_name_translation.csv": 71,
}

# ===== PostgreSQL（数据仓库）=====
# 用 5433 端口，避免和你电脑上已有的 PostgreSQL（默认 5432）冲突
PG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", "5433")),
    "user": os.getenv("PG_USER", "ecom"),
    "password": os.getenv("PG_PASSWORD", "ecom"),
    "dbname": os.getenv("PG_DB", "ecom"),
}

# ===== Kafka =====
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "order_events"                      # 订单事件的主题名

# ===== Spark =====
SPARK_VERSION = "4.3.0"                     # 和 requirements.txt 里的 pyspark 保持一致
