"""实验：水位线设多长合适？设得越短，内存占用越少，但迟到的订单会丢；设得越长越安全。

    python -m stream.experiment        （需要先运行 python -m stream.replay --to files，大约 6 分钟）
"""
import csv
import subprocess
import sys

import config
from stream.reconcile import compare


def main() -> None:
    rows = []
    for w in ("10 minutes", "30 minutes", "60 minutes", "120 minutes"):
        subprocess.run([sys.executable, "-m", "stream.job", "--source", "files", "--once", "--reset", "--watermark", w],
                       check=True, cwd=config.ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        r = compare("2017-11-20", "2017-11-27")
        lost = r["batch_orders"] - r["stream_orders"]
        rows.append({"watermark": w, **r, "lost_orders": lost})
        print(f"水位线 {w:<12} 丢了 {lost} 单，共 {r['batch_orders']} 单")
    with open(config.ROOT / "outputs" / "watermark_experiment.csv", "w", newline="", encoding="utf-8") as f:
        out = csv.DictWriter(f, rows[0])
        out.writeheader()
        out.writerows(rows)


if __name__ == "__main__":
    main()
