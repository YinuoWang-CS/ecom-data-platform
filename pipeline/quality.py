"""数据质量报告：每一层的行数对不对得上，发现了哪些问题，怎么处理的。

    python -m pipeline.quality        （结果写进 outputs/quality_report.json）
"""
import json
import sys

import psycopg

import config

# 每条检查：(说明, SQL, 处理方式)。SQL 返回一个数字：有问题的行数
CHECKS = [
    ("时间顺序奇怪的订单（发货早于付款确认等）",
     "SELECT COUNT(*) FROM raw.orders WHERE has_odd_times", "放行，打标记 has_odd_times"),
    ("付款金额和商品 + 运费差 1 元以上",
     "SELECT COUNT(*) FROM marts.fct_orders WHERE items > 0 AND paid_value IS NOT NULL "
     "AND ABS(goods_value + freight_value - paid_value) > 1", "放行，dbt 测试给出警告"),
    ("没有商品明细的订单（多数是取消或缺货）",
     "SELECT COUNT(*) FROM marts.fct_orders WHERE items = 0", "保留，商品金额记为 0"),
    ("没有品类的商品",
     "SELECT COUNT(*) FROM raw.products WHERE category = 'unknown'", "品类写成 unknown"),
    ("客户邮编找不到坐标",
     "SELECT COUNT(*) FROM raw.customers c LEFT JOIN raw.zips z USING (zip) WHERE z.zip IS NULL",
     "距离留空，不参与距离分析"),
]
# 必须成立的等式：两边不一样就说明管道有 bug，任务直接失败
MUST_EQUAL = [
    ("订单数：raw = 事实表", "SELECT COUNT(*) FROM raw.orders", "SELECT COUNT(*) FROM marts.fct_orders"),
    ("商品总额：明细 = 事实表", "SELECT SUM(price) FROM raw.order_items", "SELECT SUM(goods_value) FROM marts.fct_orders"),
    ("送达订单数：事实表 = 物流月报", "SELECT COUNT(*) FROM marts.fct_orders WHERE status = 'delivered'",
     "SELECT SUM(delivered_orders) FROM marts.mart_delivery_monthly"),
]


def count_quarantined() -> int:
    """数一数隔离区里有多少行。"""
    ids = set()
    for f in config.BAD.glob("orders_*/part-*.json"):
        for line in f.read_text(encoding="utf-8").splitlines():
            ids.add(json.loads(line)["order_id"])       # 用集合去重：同一个月重跑不会重复数
    return len(ids)


def main() -> None:
    report = {"隔离的订单（状态已送达但没有送达时间）": count_quarantined(), "问题": [], "对账": []}
    ok = True
    with psycopg.connect(**config.PG) as con:
        for name, sql, action in CHECKS:
            n = con.execute(sql).fetchone()[0]
            report["问题"].append({"问题": name, "行数": n, "处理": action})
            print(f"{n:>8,}  {name} → {action}")
        for name, left, right in MUST_EQUAL:
            a, b = con.execute(left).fetchone()[0], con.execute(right).fetchone()[0]
            ok &= a == b
            report["对账"].append({"检查": name, "左": str(a), "右": str(b), "通过": a == b})
            print(f"{'通过' if a == b else '失败'}  {name}：{a} / {b}")
    (config.ROOT / "outputs").mkdir(exist_ok=True)
    (config.ROOT / "outputs" / "quality_report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    sys.exit(0 if ok else 1)                            # 退出码不是 0，Airflow 就会标记任务失败


if __name__ == "__main__":
    main()
