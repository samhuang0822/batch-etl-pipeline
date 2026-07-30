# End-to-End Batch Pipeline (PySpark + Airflow)

Messy ecommerce CSVs → bronze → silver → gold analytics, orchestrated by Airflow with data quality gates.

## Folder structure

```text
batch-etl-pipeline/
├── dags/
│   ├── ecommerce_batch_etl.py      # Airflow DAG
│   └── ecommerce_batch_etl.md      # DAG docs shown in UI
├── spark/
│   ├── jobs/
│   │   ├── ingest_raw.py           # raw CSV → bronze parquet
│   │   ├── transform_silver.py     # clean, dedupe, joins
│   │   ├── build_analytics.py      # gold marts
│   │   └── run_quality_checks.py   # DQ gate
│   └── lib/
│       ├── logging_utils.py
│       └── spark_session.py
├── data/
│   ├── raw/                        # messy source CSVs
│   ├── bronze/                     # ingested
│   ├── silver/                     # cleaned + joined
│   └── gold/                       # analytics tables
├── logs/                           # job + DQ reports
├── config/
├── scripts/
│   ├── run_pipeline.sh             # local full run
│   ├── start.sh                    # Airflow stack
│   └── stop.sh
├── docker-compose.yml
├── Dockerfile.airflow
└── requirements.txt
```

## DAG graph

```text
start
  └─ ingest_raw
       └─ transform_silver
            └─ build_analytics
                 └─ data_quality_checks
                      └─ end
```

## What the pipeline does

1. **Raw ingestion** – load messy `customers` / `products` / `orders` CSVs into bronze Parquet with ingest metadata  
2. **Transforms** – normalize IDs/dates/status, remove duplicates, join to a `fact_orders` table  
3. **Analytics** – `daily_sales`, `category_performance`, `customer_ltv`  
4. **DQ checks** – uniqueness, null rates, non-negative amounts, FK integrity (fails the DAG on breach)  
5. **Logging** – structured stdout + `logs/*.log` and `logs/dq_report_*.json`

## Quick start

Local Spark run (needs Java + `pip install pyspark==3.5.1`):

```bash
chmod +x scripts/*.sh
./scripts/run_pipeline.sh
```

Airflow UI (DAG graph + task logs):

```bash
./scripts/start.sh
# http://localhost:8088  → admin / admin  → ecommerce_batch_etl
```

## Messy data examples

- mixed date formats (`ISO`, `dd/MM/yyyy HH:mm`)
- duplicate orders / customers
- bad emails, negative quantities, orphan customer ids
- inconsistent casing (`GBP`/`gbp`, `Completed`/`completed`)

## Screenshots

<img width="1906" height="440" alt="image" src="https://github.com/user-attachments/assets/e6142842-a225-447b-9635-481c80a2aeee" />
<img width="1896" height="904" alt="image" src="https://github.com/user-attachments/assets/3ddcef94-d9f5-48cf-89d5-44dba54fe23e" />
<img width="1902" height="962" alt="image" src="https://github.com/user-attachments/assets/8099c2da-bd0b-4327-9074-e0bf33f6fa35" />


