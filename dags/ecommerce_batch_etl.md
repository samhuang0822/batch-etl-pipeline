# Ecommerce Batch ETL

## DAG graph

```text
start
  └─ ingest_raw
       └─ transform_silver
            └─ build_analytics
                 └─ data_quality_checks
                      └─ end
```

## Layers

| Layer | Path | Purpose |
|---|---|---|
| Raw | `data/raw/*.csv` | Messy source extracts |
| Bronze | `data/bronze/` | Typed ingest + metadata |
| Silver | `data/silver/` | Cleaned dims/facts (deduped, joined) |
| Gold | `data/gold/` | Analytics marts |

## Quality gates

`data_quality_checks` fails the DAG if uniqueness, null, non-negative, or FK checks fail.
