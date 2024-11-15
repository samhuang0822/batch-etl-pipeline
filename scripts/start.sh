#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

echo "Starting Airflow batch ETL stack..."
docker compose up -d --build

echo
echo "Airflow UI : http://localhost:8088  (admin / admin)"
echo "DAG        : ecommerce_batch_etl"
echo
echo "Local Spark run (no Airflow): ./scripts/run_pipeline.sh"
echo
docker compose ps
