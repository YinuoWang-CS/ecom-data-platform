"""流处理的测试：把事件写成几个文件，当成一批一批到达的数据。"""
import json
import os
import time

from stream.events import add_problems
from stream.job import SCHEMA, hourly_sales, parse


def event(eid, at, state="SP", amount=10.0):
    return json.dumps({"event_id": eid, "event_type": "order_placed", "event_time": at, "order_id": eid,
                       "state": state, "amount": amount})


def run_stream(spark, tmp_path, batches, watermark="1 hour"):
    """每个 batch 写成一个文件，依次处理，返回最终的 {(小时, 州): (订单数, 金额)}。"""
    source, now, result = tmp_path / "in", time.time(), {}
    source.mkdir()
    for i, lines in enumerate(batches):
        f = source / f"{i:03d}.json"
        f.write_text("\n".join(lines) + "\n", encoding="utf-8")
        os.utime(f, (now + i, now + i))

    def collect(df, _):
        for r in df.collect():                                  # update 模式：同一个窗口后来的覆盖之前的
            result[r.window_start, r.state] = (r.orders, r.goods_value)

    raw = spark.readStream.option("maxFilesPerTrigger", 1).text(str(source)).withColumnRenamed("value", "text")
    good, _ = parse(raw)
    q = (hourly_sales(good, watermark).writeStream.outputMode("update").foreachBatch(collect)
         .option("checkpointLocation", str(tmp_path / "ck")).trigger(availableNow=True).start())
    q.awaitTermination(120)
    return result


def test_duplicates_count_once(spark, tmp_path):
    e = event("a", "2017-11-24T10:05:00")
    out = run_stream(spark, tmp_path, [[e, e], [e]])
    assert out == {("2017-11-24 10:00:00", "SP"): (1, 10.0)}


def test_late_event_goes_to_its_own_hour(spark, tmp_path):
    out = run_stream(spark, tmp_path, [
        [event("a", "2017-11-24T10:05:00")],
        [event("b", "2017-11-24T11:10:00")],
        [event("c", "2017-11-24T10:50:00")],                    # 迟到：11 点多才收到 10:50 的订单
    ])
    assert out["2017-11-24 10:00:00", "SP"] == (2, 20.0)        # 仍然算进 10 点
    assert out["2017-11-24 11:00:00", "SP"] == (1, 10.0)


def test_event_later_than_the_watermark_is_dropped(spark, tmp_path):
    out = run_stream(spark, tmp_path, [
        [event("a", "2017-11-24T10:05:00")],
        [event("b", "2017-11-24T13:00:00")],                    # 看到 13:00，水位线推到 12:00
        [event("c", "2017-11-24T13:05:00")],                    # Spark 判断「太迟」时，用的是上一批的水位线，所以多来一批
        [event("d", "2017-11-24T10:50:00")],                    # 10 点的窗口已经关了，不再等
    ])
    assert out["2017-11-24 10:00:00", "SP"] == (1, 10.0)


def test_broken_messages_are_separated(spark):
    no_amount = event("b", "2017-11-24T10:05:00", amount=None)          # 格式对，但是没有金额
    raw = spark.createDataFrame([(event("a", "2017-11-24T10:05:00"),), (no_amount,), ('{"event_id": "x", "ev',), ("{}",)], ["text"])
    good, dead = parse(raw)
    assert good.count() == 1
    assert dead.count() == 3


def test_schema_has_all_event_fields():
    names = {part.split()[0] for part in SCHEMA.split(", ")}
    assert names == set(json.loads(event("a", "2017-11-24T10:05:00")))


def test_problem_injection_is_repeatable():
    events = [json.loads(event(str(i), "2017-11-24T10:05:00")) for i in range(500)]
    a, b = add_problems(events, seed=1), add_problems(events, seed=1)
    assert a == b                                               # 种子一样，结果就一样
    assert len(a) > 500                                         # 有重复和坏消息，所以变多了
