# DAG graph

```text
start
  │
  ▼
ingest_raw                # CSV → bronze parquet
  │
  ▼
transform_silver          # clean / dedupe / joins
  │
  ▼
build_analytics           # gold marts
  │
  ▼
data_quality_checks       # gate (fail stops DAG)
  │
  ▼
end
```

Task dependencies are linear so lineage is obvious in the Airflow Graph view.
