"""下载 9 张 CSV，并核对行数。已经下载过的不会重复下载。"""
import csv
import shutil
import urllib.request

import config


def count_rows(path) -> int:
    """数行数。评论里有换行符，不能直接数 \\n，要用 csv 模块解析。"""
    with open(path, encoding="utf-8-sig", newline="") as f:
        return sum(1 for _ in csv.reader(f)) - 1            # 减去表头


def main() -> None:
    config.RAW.mkdir(parents=True, exist_ok=True)
    for name, expected in config.SOURCE_FILES.items():
        path = config.RAW / name
        if not path.exists():
            tmp = path.with_suffix(".tmp")                  # 先下到临时文件，下完再改名
            with urllib.request.urlopen(config.SOURCE_URL + name, timeout=120) as r, open(tmp, "wb") as f:
                shutil.copyfileobj(r, f)
            tmp.rename(path)                                # 这样中途断网也不会留下半个文件
        rows = count_rows(path)
        if rows != expected:
            raise ValueError(f"{name} 行数不对：{rows}，应该是 {expected}。删掉这个文件再下载一次")
        print(f"{name:<44}{rows:>10,} 行  ✓")


if __name__ == "__main__":
    main()
