"""Airflow DAG：每月跑一次批处理。

DAG = 有向无环图：把任务和先后顺序画成一张图，Airflow 按顺序执行，失败会自动重试。
打开后会自动补跑 2018 年 6、7、8 三个月（catchup=True），用来演示「回填」。
"""
import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

PROJECT = os.getenv("ECOM_PROJECT", str(Path(__file__).resolve().parents[2]))
BIN = f"{PROJECT}/.venv/bin" if not os.getenv("ECOM_BIN") else os.environ["ECOM_BIN"]

# 这次运行负责哪个月。Airflow 会在运行时把它换成真正的月份，例如 2018-06
MONTH = "{{ data_interval_start.strftime('%Y-%m') }}"

with DAG(
    dag_id="ecom_monthly",
    # 每月 1 号 0 点运行，处理刚刚过完的那个月
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=pendulum.datetime(2018, 6, 1, tz="UTC"),
    end_date=pendulum.datetime(2018, 8, 1, tz="UTC"),
    catchup=True,                               # 自动补跑过去没跑的月份
    max_active_runs=1,                          # 一个月一个月来，避免同时写同一张表
    default_args={
        "retries": 2,                           # 失败后再试 2 次
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=20),     # 超过 20 分钟就算失败，防止卡死
    },
    tags=["电商", "批处理"],
) as dag:

    def step(task_id: str, command: str) -> BashOperator:
        return BashOperator(task_id=task_id, bash_command=command, cwd=PROJECT, append_env=True,
                            env={"PATH": f"{BIN}:{os.environ['PATH']}"})

    check_files = step("check_files", "python -m pipeline.download")
    clean = step("spark_clean", f"python -m pipeline.clean --start {MONTH} --end {MONTH}")
    load = step("load_warehouse", f"python -m pipeline.load --start {MONTH} --end {MONTH}")
    dbt = step("dbt_build", "cd dbt && dbt build --profiles-dir . "
                            f"--vars '{{start: {MONTH}, end: {MONTH}}}'")
    quality = step("quality_report", "python -m pipeline.quality")

    # 先后顺序：前一个成功，后一个才开始
    check_files >> clean >> load >> dbt >> quality
