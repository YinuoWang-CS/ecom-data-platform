"""清洗规则的测试：每条规则用几行小数据验证。"""
import sys
from datetime import datetime

from pipeline import transforms as T

ORDER_COLS = ["order_id", "customer_id", "order_status", *T.ORDER_TIMES]


def order(oid, status="delivered", bought="2018-01-01 10:00:00", approved="2018-01-01 11:00:00",
          shipped="2018-01-02 10:00:00", delivered="2018-01-05 10:00:00", promised="2018-01-10 00:00:00", customer="c1"):
    return (oid, customer, status, bought, approved, shipped, delivered, promised)


def test_spark_uses_the_same_python(spark):
    # Spark 启动的 Python 要和现在的一样。以前没有指定，系统的 python3 版本不同时，10 个测试会报错
    assert spark.sparkContext.pythonExec == sys.executable


def test_good_order_passes(spark):
    df = T.clean_orders(spark.createDataFrame([order("a")], ORDER_COLS))
    good, bad = T.split_bad(df)
    row = good.collect()[0]
    assert bad.count() == 0
    assert row.purchase_month == "2018-01"
    assert row.has_odd_times is False


def test_bad_orders_are_quarantined_with_reason(spark):
    rows = [
        order("no_date", delivered=None),                               # 已送达却没有送达时间
        order("time_travel", delivered="2017-12-31 10:00:00"),          # 送达早于下单
        order("broken_time", bought="not a date"),                      # 时间格式坏掉
        order("cancelled_ok", status="canceled", shipped=None, delivered=None),     # 取消的订单没有发货和送达时间是正常的
    ]
    good, bad = T.split_bad(T.clean_orders(spark.createDataFrame(rows, ORDER_COLS)))
    assert [(r.order_id, r.has_odd_times) for r in good.collect()] == [("cancelled_ok", False)]
    assert {r.order_id: r.bad_reason for r in bad.collect()} == {
        "no_date": "状态是已送达，但没有送达时间",
        "time_travel": "送达早于下单",
        "broken_time": "缺少下单时间",
    }


def test_odd_times_are_flagged_not_dropped(spark):
    rows = [order("odd", approved="2018-01-03 10:00:00", shipped="2018-01-02 10:00:00")]
    good, _ = T.split_bad(T.clean_orders(spark.createDataFrame(rows, ORDER_COLS)))
    assert good.collect()[0].has_odd_times is True


def test_only_latest_review_is_kept(spark):
    cols = ["review_id", "order_id", "review_score", "review_creation_date", "review_answer_timestamp",
            "review_comment_message"]
    rows = [("r1", "a", "1", "2018-01-01 00:00:00", "2018-01-02 00:00:00", "ruim"),
            ("r2", "a", "5", "2018-01-05 00:00:00", "2018-01-06 00:00:00", None),
            ("r3", "b", "9", "2018-01-05 00:00:00", "2018-01-06 00:00:00", None)]      # 9 分不合法
    out = T.latest_review(spark.createDataFrame(rows, cols)).collect()
    assert [(r.order_id, r.score) for r in out] == [("a", 5)]


def test_zip_codes_get_leading_zeros_back(spark):
    df = spark.createDataFrame([("9790",), ("14409",), ("01037",)], ["z"]).select(T.zip5("z").alias("zip"))
    assert [r.zip for r in df.collect()] == ["09790", "14409", "01037"]


def test_zip_center_ignores_points_outside_brazil(spark):
    cols = ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng"]
    rows = [("1037", "-23.5", "-46.6"), ("1037", "-23.6", "-46.6"), ("1037", "-23.6", "-46.7"),
            ("1037", "45.0", "9.0")]                                    # 这个点在意大利
    r = T.zip_centers(spark.createDataFrame(rows, cols)).collect()[0]
    assert (r.zip, r.points) == ("01037", 3)
    assert -23.6 <= r.lat <= -23.5


def test_duplicate_orders_are_removed(spark):
    rows = [order("a"), order("a"), order("b")]                         # a 出现两次
    df = T.clean_orders(spark.createDataFrame(rows, ORDER_COLS))
    assert sorted(r.order_id for r in df.collect()) == ["a", "b"]


def test_products_are_translated_and_measured(spark):
    cols = ["product_id", "product_category_name", "product_weight_g", "product_length_cm", "product_height_cm",
            "product_width_cm", "product_description_lenght", "product_photos_qty"]
    raw = spark.createDataFrame([("p1", "brinquedos", "500", "10", "20", "30", "80", "2"),
                                 ("p2", None, "x", "10", "20", "30", None, None)], cols)
    names = spark.createDataFrame([("brinquedos", "toys")], ["product_category_name", "product_category_name_english"])
    p1, p2 = sorted(T.clean_products(raw, names).collect(), key=lambda r: r.product_id)
    assert (p1.category, p1.weight_g, p1.volume_cm3, p1.description_length) == ("toys", 500, 6000, 80)
    assert (p2.category, p2.weight_g) == ("unknown", None)              # 没有品类；重量不是数字


def test_times_are_utc(spark):
    # Spark 里的时间固定用 UTC，转成文字后应该和原文一样
    df = T.clean_orders(spark.createDataFrame([order("a")], ORDER_COLS))
    text = df.selectExpr("CAST(purchased_at AS STRING) AS t").collect()[0].t
    assert datetime.fromisoformat(text) == datetime(2018, 1, 1, 10)
