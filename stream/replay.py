"""重放事件：把历史订单按时间顺序重新发一遍。

    python -m stream.replay --to kafka --speed 1800     # 发到 Kafka，1 秒 = 历史上的 30 分钟
    python -m stream.replay --to files                  # 不用 Kafka，直接写成文件（测试用）
"""
import argparse
import os
import shutil
import time

import config
from stream.events import add_problems, clean_events


def to_files(messages, per_file: int = 50) -> int:
    """每 50 条写一个文件，流处理会把每个文件当成一小批新数据。"""
    shutil.rmtree(config.STREAM_IN, ignore_errors=True)
    config.STREAM_IN.mkdir(parents=True)
    now = time.time()
    for n, i in enumerate(range(0, len(messages), per_file)):
        path = config.STREAM_IN / f"part-{n:05d}.json"
        path.write_text("\n".join(text for _, _, text in messages[i:i + per_file]) + "\n", encoding="utf-8")
        # Spark 按「修改时间」决定先读哪个文件。这里手动错开 1 秒，保证按顺序读。
        # 不这样做的话，新事件可能先被读到，水位线一下子推到最后，前面的事件全被当成迟到丢掉
        os.utime(path, (now + n, now + n))
    return len(messages)


def to_kafka(messages, speed: float) -> int:
    from confluent_kafka import KafkaError, KafkaException, Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    # 建主题，分 3 个区。admin 要先存成变量：直接写成一行的话，对象会被提前回收，建主题就失败了
    admin = AdminClient({"bootstrap.servers": config.KAFKA})
    for future in admin.create_topics([NewTopic(config.TOPIC, 3, 1)]).values():
        try:
            future.result()
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:     # 已经存在没关系，其他错误要报出来
                raise

    producer = Producer({
        "bootstrap.servers": config.KAFKA,
        "enable.idempotence": True,                         # 生产者重试时，Kafka 自己去重
        "acks": "all",                                      # 等所有副本都写好才算成功
        "linger.ms": 20,                                    # 攒 20 毫秒一起发，效率更高
    })
    failed = 0

    def on_delivery(err, _msg):
        nonlocal failed
        failed += err is not None

    begin, first = time.time(), messages[0][0]
    for arrive, key, text in messages:
        due = (arrive - first).total_seconds() / speed      # 按比例加速播放
        wait = due - (time.time() - begin)
        if wait > 0:
            producer.poll(0)
            time.sleep(wait)
        # 用订单号当键：同一个订单的事件进同一个分区，顺序不会乱
        producer.produce(config.TOPIC, key=key, value=text, on_delivery=on_delivery)
        producer.poll(0)
    producer.flush(30)
    if failed:
        raise RuntimeError(f"有 {failed} 条消息发送失败")
    return len(messages)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--start", default="2017-11-20")         # 默认重放 2017 年黑色星期五前后一周
    p.add_argument("--end", default="2017-11-27")
    p.add_argument("--to", choices=["kafka", "files"], default="kafka")
    p.add_argument("--speed", type=float, default=1800)
    a = p.parse_args()
    messages = add_problems(clean_events(a.start, a.end))
    n = to_kafka(messages, a.speed) if a.to == "kafka" else to_files(messages)
    print(f"已发送 {n:,} 条消息")


if __name__ == "__main__":
    main()
