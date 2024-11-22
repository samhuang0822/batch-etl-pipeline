# Folder structure

```text
batch-etl-pipeline/
├── dags/                 Airflow DAG + graph docs
├── spark/jobs/           PySpark batch stages
├── spark/lib/            shared logging + Spark session
├── data/raw|bronze|silver|gold
├── logs/                 job logs + DQ JSON reports
├── config/               Airflow env
├── scripts/              local + compose helpers
├── docker-compose.yml
└── Dockerfile.airflow    Airflow image with Java + PySpark
```

Medallion layout keeps each stage inspectable for interviews.
