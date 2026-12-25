# 常用命令。在终端输入 make 加上名字就能运行，例如：make batch
PY = .venv/bin/python
DBT_VARS = {start: 2016-09, end: 2018-10}

.PHONY: setup up down data batch report stream replay reconcile test airflow

setup:       ## 创建虚拟环境，安装依赖（uv 会自动下载 Python 3.12）
	uv venv --python 3.12 .venv
	uv pip install --python .venv -r requirements.txt

up:          ## 启动数据库、Kafka、Grafana
	docker compose up -d

down:        ## 停止（数据还在）
	docker compose down

data:        ## 下载原始数据（约 120 MB）
	$(PY) -m pipeline.download

batch: data  ## 批处理：清洗 → 入库 → 建模和测试 → 质量报告
	$(PY) -m pipeline.clean --reset
	$(PY) -m pipeline.load
	cd dbt && ../.venv/bin/dbt build --profiles-dir . --full-refresh --vars '$(DBT_VARS)'
	$(PY) -m pipeline.quality

report:      ## 业务分析的图表，和给 Tableau 的数据
	$(PY) -m pipeline.report
	$(PY) -m pipeline.export
	$(PY) tableau/build_workbook.py

stream:      ## 启动流处理（一直运行，Ctrl+C 停止）
	$(PY) -m stream.job --source kafka --reset

replay:      ## 另开一个终端：把历史订单重放到 Kafka
	$(PY) -m stream.replay --to kafka --speed 1800

reconcile:   ## 对账：流处理和批处理的结果是否一致
	$(PY) -m stream.reconcile

test:        ## 单元测试
	$(PY) -m pytest -q

airflow:     ## 启动 Airflow，打开 http://localhost:8080
	./airflow/start.sh
