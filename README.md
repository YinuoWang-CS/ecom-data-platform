# E-commerce Data Platform: Batch and Real-time Streaming

English | [中文](README.zh-CN.md)

A small data platform built on 100,000 real orders from Olist, a Brazilian e-commerce company. Every step checks the data, and running it again does no harm.

The business question: **how unhappy does a late order make a customer, and who is responsible?**

[![Delivery dashboard](docs/images/dashboard.png)](https://public.tableau.com/app/profile/wang.yinuo7564/viz/olist_delivery_17981198865850/sheet0)

👉 [Open the dashboard on Tableau Public](https://public.tableau.com/app/profile/wang.yinuo7564/viz/olist_delivery_17981198865850/sheet0). Click a state on the map and the other charts follow.

**Tech:** Spark (batch and Structured Streaming) · Kafka · Airflow · dbt · PostgreSQL · Grafana · Tableau · Docker Compose · GitHub Actions · Python · SQL

## Architecture

```mermaid
flowchart LR
    subgraph batch["Batch: once a month, scheduled by Airflow"]
        A[9 CSV files] --> B[Spark cleaning]
        B -->|bad records| Q[Quarantine]
        B --> C[Parquet<br/>partitioned by month]
        C -->|COPY| D[(PostgreSQL<br/>raw layer)]
        D --> E[dbt<br/>staging → marts]
        E --> T[Tableau]
    end
    subgraph streaming["Streaming: always running"]
        R[Order event replay] --> K[[Kafka]]
        K --> S[Spark Structured<br/>Streaming]
        S -->|bad messages| X[Dead-letter table]
        S -->|upsert| P[(PostgreSQL<br/>stream layer)]
        P --> G[Grafana live dashboard]
    end
    D -. reconciliation .- P
```

## Main results

**Business**

| Finding | Numbers |
|---|---|
| Late delivery hurts ratings badly | 4.29 stars on time, 2.27 stars late |
| A few late orders bring many bad reviews | 6.8% of orders are late, but they make up 32% of bad reviews |
| 3 days late is the tipping point | 1–3 days late: 3.29 stars; 4–7 days late: 2.10 stars |
| The problem is mostly logistics, not sellers | In 72% of late orders the seller shipped on time |
| Rio de Janeiro (RJ) stands out | It is not especially far, yet 12.1% of its orders are late; São Paulo has 4.5% |

![Rating by days early or late](figures/fig1_late_vs_score.png)

*Average rating by how many days early (blue) or late (orange) an order arrived. Chart labels are in Chinese.*

![Distance and late rate by state](figures/fig3_state_distance_late.png)

*Each circle is a state: distance from seller to customer (x) against late rate (y). Bigger circles have more orders. Chart labels are in Chinese.*

**Engineering**

| Design | Measured |
|---|---|
| Streaming results reconciled with batch | 2,979 orders and R$407,169.06 match exactly (with 2% duplicates, 3% late events and 0.5% bad messages added on purpose) |
| Watermark (how long to wait for late data) | Waiting 10 minutes drops 8 orders, 30 minutes drops 1, 60 minutes or more drops none |
| Partition by month, not by day | Files went from 634 to 25; read time went from 4.55 s to 0.22 s |
| Writing to the database with COPY | 50,000 rows: 2.94 s with row-by-row INSERT, 0.02 s with COPY |
| Tests | 20 dbt data tests, 5 dbt unit tests and 17 Python unit tests. I broke the rules on purpose in 19 places to check the tests: at first they caught only 8, and after adding tests they catch all of them |

**A real problem found by the data quality checks**

Zip codes in the customer table had lost their leading zero (`09790` became `9790`). Because of this, 24,266 customers (24%) had no coordinates, almost all of them in or around the city of São Paulo. After adding the zero back, only 280 were left.

## How to run

You need Docker Desktop, Java 21 and [uv](https://docs.astral.sh/uv/) (to manage the Python environment).

```bash
make setup      # install dependencies
make up         # start PostgreSQL, Kafka and Grafana
make batch      # batch: download → clean → load → model and test
make report     # business charts, Tableau data and workbook
```

The real-time part needs two terminals:

```bash
make stream     # terminal 1: start stream processing
make replay     # terminal 2: replay the orders of Black Friday week 2017
```

Open http://localhost:3000 to watch the Grafana dashboard, then run `make reconcile` to check the totals.

Also: `make airflow` starts the scheduler and `make test` runs the tests.

### Cleaning step on Databricks

`databricks/clean_on_databricks.ipynb` runs the same cleaning rules on Databricks Free Edition (serverless). Raw files go to a Volume and results are saved as Delta tables. All six check totals match the local run, for example 99,433 valid orders and 280 customers without coordinates. Import the notebook into a workspace and run it from top to bottom.

## Files

| Location | Content |
|---|---|
| `pipeline/transforms.py` | Cleaning rules, each one tested |
| `pipeline/clean.py`, `load.py` | Spark cleaning and idempotent database writes |
| `databricks/clean_on_databricks.ipynb` | The cleaning step on Databricks, with Delta tables (notes in Chinese) |
| `pipeline/quality.py` | Data quality report; the job fails if the numbers do not add up |
| `dbt/models/` | staging (3 views) and marts (6 tables, including an incremental model and SCD2 price history); `_unit_tests.yml` checks formulas with a few rows of fake data |
| `stream/job.py` | Streaming: deduplication, watermark, event-time windows, dead letters |
| `stream/experiment.py` | Experiment on watermark length |
| `airflow/dags/` | Monthly schedule with automatic retries and backfill |
| `tableau/build_workbook.py` | Builds the Tableau workbook from code |

## Limitations

- There are only 100,000 orders, which pandas could also handle. I used Spark to practise code that can scale to big data.
- The real-time events are replayed from historical orders. Duplicates, late events and bad messages are added on purpose.
- In a real system, order status keeps changing and needs CDC (change data capture). The source data here is a snapshot of the final state.
- "Distance" is straight-line distance, not the real transport route.

## Data source

[work-at-olist-data](https://github.com/olist/work-at-olist-data), Olist's official repository (MIT license). It is downloaded when you run the project and is not included here. The same data is also published on Kaggle (CC BY-NC-SA 4.0), and the dashboard credits the source under that stricter license.

## Author

Wang Yinuo · [GitHub](https://github.com/YinuoWang-CS) · [LinkedIn](https://www.linkedin.com/in/wangyenak)
