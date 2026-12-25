"""写库的测试：需要 PostgreSQL 和清洗好的数据。"""
import pytest

import config
from pipeline.load import DIMS, FACTS, load


def counts(cur):
    return {t: cur.execute(f"SELECT COUNT(*) FROM raw.{t}").fetchone()[0] for t in (*DIMS, *FACTS)}


def test_loading_twice_does_not_duplicate(pg):
    if not (config.CLEAN / "orders").exists():
        pytest.skip("还没有清洗好的数据，先运行 python -m pipeline.clean")
    with pg.cursor() as cur:
        load(cur, "2018-08", "2018-08")
        first = counts(cur)
        load(cur, "2018-08", "2018-08")                         # 同一个月再来一次
        assert counts(cur) == first
