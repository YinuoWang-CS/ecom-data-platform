"""所有测试共用一个 SparkSession，启动一次就行，节省时间。"""
import psycopg
import pytest

import config
from pipeline.spark_session import get_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark("tests", ui=False)
    yield session
    session.stop()


@pytest.fixture()
def pg():
    """数据库连接。没有启动数据库时跳过这些测试，而不是报错。"""
    try:
        con = psycopg.connect(**config.PG, connect_timeout=2)
    except psycopg.OperationalError:
        pytest.skip("没有连上 PostgreSQL，先运行 docker compose up -d")
    yield con
    con.rollback()                      # 测试里的改动全部撤销，不影响真正的数据
    con.close()
