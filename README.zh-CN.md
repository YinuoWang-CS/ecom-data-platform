# 电商数据平台：批处理 + 实时流处理

[English](README.md) | 中文

用巴西电商 Olist 的 10 万个真实订单，搭建一个小型数据平台。每一步都有数据检查，重复运行也不会出错。

它回答的业务问题：**订单晚到，会让客户多不满意？责任在谁？**

[![物流看板](docs/images/dashboard.png)](https://public.tableau.com/app/profile/wang.yinuo7564/viz/olist_delivery_17981198865850/sheet0)

👉 [在 Tableau Public 打开这个看板](https://public.tableau.com/app/profile/wang.yinuo7564/viz/olist_delivery_17981198865850/sheet0)，点地图上的一个州，其他图会跟着变。

**技术：** Spark（批处理和 Structured Streaming）· Kafka · Airflow · dbt · PostgreSQL · Grafana · Tableau · Docker Compose · GitHub Actions · Python · SQL

## 架构

```mermaid
flowchart LR
    subgraph 批处理：每月一次，由 Airflow 调度
        A[9 张 CSV] --> B[Spark 清洗]
        B -->|不合格的数据| Q[隔离区]
        B --> C[Parquet<br/>按月分区]
        C -->|COPY| D[(PostgreSQL<br/>raw 层)]
        D --> E[dbt<br/>staging → marts]
        E --> T[Tableau]
    end
    subgraph 流处理：一直运行
        R[订单事件重放] --> K[[Kafka]]
        K --> S[Spark Structured<br/>Streaming]
        S -->|坏消息| X[死信表]
        S -->|upsert| P[(PostgreSQL<br/>stream 层)]
        P --> G[Grafana 实时看板]
    end
    D -. 对账 .- P
```

## 主要结果

**业务**

| 发现 | 数字 |
|---|---|
| 晚到严重影响评分 | 准时 4.29 分，晚到 2.27 分 |
| 少数晚到订单带来大量差评 | 6.8% 的订单晚到，却占了 32% 的差评 |
| 晚 3 天是分界线 | 晚 1–3 天：3.29 分；晚 4–7 天：2.10 分 |
| 问题主要在物流，不在卖家 | 72% 的晚到订单，卖家是准时发货的 |
| 里约（RJ）有异常 | 距离和其他州差不多，晚到率 12.1%，圣保罗只有 4.5% |

![晚到天数和评分](figures/fig1_late_vs_score.png)

![各州距离和晚到率](figures/fig3_state_distance_late.png)

**工程**

| 设计 | 实测 |
|---|---|
| 流处理和批处理对账 | 2,979 个订单、407,169.06 雷亚尔，完全一致（故意加了 2% 重复、3% 迟到、0.5% 坏消息） |
| 水位线（最多等迟到数据多久） | 等 10 分钟丢 8 单，30 分钟丢 1 单，60 分钟以上不丢 |
| 按月分区，不按天 | 文件从 634 个降到 25 个，读取从 4.55 秒降到 0.22 秒 |
| 用 COPY 写数据库 | 5 万行：逐行 INSERT 2.94 秒，COPY 0.02 秒 |
| 测试 | dbt 20 个数据测试 + 5 个单元测试，Python 17 个单元测试。故意把规则改错 19 处来检查测试：原来只能发现 8 处，补了测试以后全部能发现 |

**数据质量检查发现的真实问题**

客户表的邮编丢了开头的 0（`09790` 变成 `9790`），导致 24,266 个客户（24%）找不到坐标，而且几乎全在圣保罗市和周边。补零以后只剩 280 个。

## 怎么运行

需要：Docker Desktop、Java 21、[uv](https://docs.astral.sh/uv/)（管理 Python 环境）。

```bash
make setup      # 安装依赖
make up         # 启动 PostgreSQL、Kafka、Grafana
make batch      # 批处理：下载 → 清洗 → 入库 → 建模和测试
make report     # 业务图表、Tableau 数据和工作簿
```

实时部分，需要两个终端：

```bash
make stream     # 终端 1：启动流处理
make replay     # 终端 2：重放 2017 年黑色星期五那一周的订单
```

打开 http://localhost:3000 看 Grafana 看板，最后用 `make reconcile` 对账。

其他：`make airflow` 启动调度，`make test` 运行测试。

### 在 Databricks 上运行清洗步骤

`databricks/clean_on_databricks.ipynb` 用同样的清洗规则，在 Databricks 免费版（Serverless）上运行。原始文件放在 Volume，结果存成 Delta 表。6 个核对数字和本地运行完全一致，例如合格订单 99,433、没有位置的客户 280。把笔记本导入 Databricks，从上到下运行即可。

## 文件说明

| 位置 | 内容 |
|---|---|
| `pipeline/transforms.py` | 清洗规则，每条都有测试 |
| `pipeline/clean.py`、`load.py` | Spark 清洗，幂等写入数据库 |
| `databricks/clean_on_databricks.ipynb` | Databricks 版的清洗步骤，结果存成 Delta 表 |
| `pipeline/quality.py` | 数据质量报告，对不上账就让任务失败 |
| `dbt/models/` | staging（3 个视图）和 marts（6 张表，包括增量模型和 SCD2 价格历史），`_unit_tests.yml` 用几行假数据检查公式 |
| `stream/job.py` | 流处理：去重、水位线、按事件时间开窗、死信 |
| `stream/experiment.py` | 水位线长度实验 |
| `airflow/dags/` | 每月调度，自动重试和回填 |
| `tableau/build_workbook.py` | 用代码生成 Tableau 工作簿 |

## 局限

- 数据只有 10 万单，用 pandas 也能处理。用 Spark 是为了练习能扩展到大数据的写法。
- 实时事件由历史订单重放得到，重复、迟到和坏消息是故意加进去的。
- 真实系统里，订单状态会不断更新，需要 CDC（变更数据捕获）；这里的原始数据是最终状态的快照。
- 「距离」是直线距离，不是实际运输路线。

## 数据来源

Olist 官方仓库 [work-at-olist-data](https://github.com/olist/work-at-olist-data)，MIT 许可。运行时自动下载，不包含在本仓库里。同一份数据也公开在 Kaggle（CC BY-NC-SA 4.0），看板按这个更严格的许可注明来源。

## 作者

王艺诺（Wang Yinuo） · [GitHub](https://github.com/YinuoWang-CS) · [LinkedIn](https://www.linkedin.com/in/wangyenak)
