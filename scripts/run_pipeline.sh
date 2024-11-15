#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

export PYTHONPATH="${ROOT}/spark:${PYTHONPATH:-}"
export RAW_DIR="${RAW_DIR:-$ROOT/data/raw}"
export BRONZE_DIR="${BRONZE_DIR:-$ROOT/data/bronze}"
export SILVER_DIR="${SILVER_DIR:-$ROOT/data/silver}"
export GOLD_DIR="${GOLD_DIR:-$ROOT/data/gold}"
export LOG_DIR="${LOG_DIR:-$ROOT/logs}"
export RUN_ID="${RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}"
export DQ_REPORT_PATH="${DQ_REPORT_PATH:-$LOG_DIR/dq_report_${RUN_ID}.json}"

mkdir -p "$LOG_DIR" "$BRONZE_DIR" "$SILVER_DIR" "$GOLD_DIR"

PYTHON="${BATCH_PYTHON:-python3}"

echo "[1/4] ingest_raw"
"$PYTHON" spark/jobs/ingest_raw.py
echo "[2/4] transform_silver"
"$PYTHON" spark/jobs/transform_silver.py
echo "[3/4] build_analytics"
"$PYTHON" spark/jobs/build_analytics.py
echo "[4/4] data_quality_checks"
"$PYTHON" spark/jobs/run_quality_checks.py

echo "Pipeline complete. DQ report: $DQ_REPORT_PATH"
