#!/usr/bin/env bash
# 启动 Airflow（单机开发模式）。它的依赖很多，单独放一个虚拟环境，避免和 dbt、Spark 冲突
set -euo pipefail
cd "$(dirname "$0")/.."

VERSION=3.4.1
if [ ! -d .venv-airflow ]; then
  uv venv --python 3.12 .venv-airflow
  # 官方要求用 constraints 文件安装，保证几百个依赖的版本互相兼容
  uv pip install --python .venv-airflow "apache-airflow==${VERSION}" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${VERSION}/constraints-3.12.txt"
fi

export AIRFLOW_HOME="$PWD/airflow/home"                 # Airflow 自己的数据库和日志放这里
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False               # 不加载官方的几十个示例
export ECOM_PROJECT="$PWD"
export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES          # Mac 上避免子进程崩溃
export NO_PROXY="*"                                     # Mac 上避免查询系统代理时崩溃

echo "启动后打开 http://localhost:8080 ，用户名 admin，密码在 airflow/home/simple_auth_manager_passwords.json.generated"
exec .venv-airflow/bin/airflow standalone
