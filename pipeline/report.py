"""回答业务问题：运行 sql/insights.sql，结果存 CSV，并画 4 张图。

    python -m pipeline.report
"""
import re

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import psycopg

import config
from pipeline.plot_style import BLUE, MUTED, ORANGE, save, setup, title

OUT, FIG = config.ROOT / "outputs", config.ROOT / "figures"


def run_queries() -> dict[str, pd.DataFrame]:
    text = (config.ROOT / "sql" / "insights.sql").read_text(encoding="utf-8")
    parts = re.split(r"^-- name:\s*(\w+)\s*$", text, flags=re.MULTILINE)
    results = {}
    with psycopg.connect(**config.PG) as con:
        for name, sql in zip(parts[1::2], parts[2::2]):
            cur = con.execute(sql)
            df = pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
            df.to_csv(OUT / f"{name}.csv", index=False)
            results[name] = pd.read_csv(OUT / f"{name}.csv")        # 重新读一次，让数字列变成数字类型
            print(f"{name:<28}{len(df):>5} 行")
    return results


def fig_score(d: pd.DataFrame) -> None:
    fig, ax = plt.subplots(figsize=(9, 4.6))
    labels = d["bucket"].str.slice(2)
    late = labels.str.startswith("晚")
    ax.bar(range(len(d)), d["avg_score"], width=0.55, color=np.where(late, ORANGE, BLUE))
    for i, v in enumerate(d["avg_score"]):
        ax.text(i, v + 0.06, f"{v:.2f}", ha="center")
    ax.set_xticks(range(len(d)), labels.str.replace(" ", "\n", n=1), fontsize=10)      # 分两行写，避免挤在一起
    ax.set_ylim(0, 5)
    ax.set_ylabel("平均评分（1–5 分）")
    title(ax, "晚到超过 3 天，评分从 4.3 掉到 2.1 或更低", "按「实际送达比承诺早或晚几天」分组，96,470 单")
    save(fig, FIG / "fig1_late_vs_score.png")


def fig_month(d: pd.DataFrame) -> None:
    fig, ax = plt.subplots(figsize=(9, 4.4))
    y = d["late_rate"] * 100
    ax.plot(range(len(d)), y, color=BLUE, marker="o", markersize=7, markeredgecolor="white", markeredgewidth=1.5)
    for m, note in (("2017-11", "黑色星期五"), ("2018-03", "")):
        i = d.index[d["purchase_month"] == m][0]
        ax.annotate(f"{y[i]:.1f}% {note}", (i, y[i]), xytext=(0, 10), textcoords="offset points", ha="center")
    ax.set_xticks(range(0, len(d), 2), d["purchase_month"][::2])
    ax.set_ylim(0, 23)
    ax.set_ylabel("晚到率（%）")
    title(ax, "晚到集中在两段时间：2017 年 11 月和 2018 年 2–3 月", "每月下单的订单里，晚于承诺日期送达的比例")
    save(fig, FIG / "fig2_monthly_late_rate.png")


def fig_state(d: pd.DataFrame) -> None:
    fig, ax = plt.subplots(figsize=(8.6, 5.2))
    size = d["orders"] / d["orders"].max() * 1400 + 30
    odd = d["customer_state"] == "RJ"
    ax.scatter(d["median_km"], d["late_rate"] * 100, s=size, color=np.where(odd, ORANGE, BLUE), alpha=0.75,
               edgecolors="white", linewidths=1.5)
    for _, r in d.iterrows():
        if r["customer_state"] in ("SP", "RJ"):             # 大圆：名字写在圆里
            ax.annotate(r["customer_state"], (r["median_km"], r["late_rate"] * 100), ha="center", va="center")
        elif r["customer_state"] in ("MG", "PR", "AL", "MA", "BA", "PA"):   # 小圆：名字写在右边
            ax.annotate(r["customer_state"], (r["median_km"], r["late_rate"] * 100), xytext=(12, 0),
                        textcoords="offset points", va="center", fontsize=10)
    ax.set_xlabel("卖家到客户的直线距离中位数（公里）")
    ax.set_ylabel("晚到率（%）")
    ax.set_xlim(0, None)
    ax.set_ylim(0, 24)
    title(ax, "里约（RJ）不远，晚到率却有 12%，是圣保罗（SP）的 2.7 倍", "每个圆是一个州，圆越大订单越多")
    save(fig, FIG / "fig3_state_distance_late.png")


def fig_responsibility(d: pd.DataFrame) -> None:
    fig, axes = plt.subplots(1, 2, figsize=(9, 3.6))
    d = d.set_index("seller").loc[["卖家准时发货", "卖家发货晚"]]
    for ax, col, name in ((axes[0], "late_rate", "晚到率"), (axes[1], "share_of_late", "占所有晚到订单的比例")):
        ax.bar(range(2), d[col] * 100, width=0.42, color=[BLUE, ORANGE])
        for i, v in enumerate(d[col] * 100):
            ax.text(i, v + 1.2, f"{v:.1f}%", ha="center")
        ax.set_xticks(range(2), d.index)
        ax.set_xlim(-0.6, 1.6)
        ax.set_ylim(0, 85)
        ax.set_title(name, loc="left", fontsize=11, color=MUTED)
    fig.suptitle("卖家发货晚时，晚到率是平时的 3.9 倍；但 72% 的晚到发生在卖家准时发货之后", x=0.075, y=1.04, ha="left",
                 fontsize=13, fontweight="bold")
    save(fig, FIG / "fig4_who_is_late.png")


def main() -> None:
    OUT.mkdir(exist_ok=True)
    FIG.mkdir(exist_ok=True)
    setup()
    r = run_queries()
    fig_score(r["late_vs_score"])
    fig_month(r["monthly_late_rate"])
    fig_state(r["state_late_rate"])
    fig_responsibility(r["who_is_late"])


if __name__ == "__main__":
    main()
