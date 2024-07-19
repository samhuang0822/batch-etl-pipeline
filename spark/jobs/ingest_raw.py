#!/usr/bin/env python3
"""Ingest messy raw CSVs into bronze Parquet with ingest metadata."""

from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "spark"))

from lib.logging_utils import setup_logger  # noqa: E402
from lib.spark_session import get_spark  # noqa: E402

DATASETS = ("customers", "products", "orders")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Raw CSV → bronze Parquet ingestion")
    p.add_argument("--raw-dir", default=os.getenv("RAW_DIR", str(ROOT / "data" / "raw")))
    p.add_argument("--bronze-dir", default=os.getenv("BRONZE_DIR", str(ROOT / "data" / "bronze")))
    p.add_argument("--log-dir", default=os.getenv("LOG_DIR", str(ROOT / "logs")))
    p.add_argument("--run-id", default=os.getenv("RUN_ID", datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")))
    return p.parse_args()


def ingest_one(spark, raw_dir: Path, bronze_dir: Path, name: str, run_id: str, log) -> int:
    src = raw_dir / f"{name}.csv"
    if not src.exists():
        raise FileNotFoundError(f"missing raw file: {src}")

    df = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("mode", "PERMISSIVE")
        .csv(str(src))
    )
    out = (
        df.withColumn("_ingest_run_id", F.lit(run_id))
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.lit(src.name))
        .withColumn("_row_hash", F.md5(F.concat_ws("||", *[F.col(c).cast("string") for c in df.columns])))
    )
    dest = bronze_dir / name
    out.write.mode("overwrite").parquet(str(dest))
    count = out.count()
    log.info("ingested %s rows=%s → %s", name, count, dest)
    return count


def main() -> int:
    args = parse_args()
    log = setup_logger("ingest_raw", args.log_dir)
    spark = get_spark("batch-ingest-raw")
    raw_dir = Path(args.raw_dir)
    bronze_dir = Path(args.bronze_dir)
    bronze_dir.mkdir(parents=True, exist_ok=True)

    totals = {}
    for name in DATASETS:
        totals[name] = ingest_one(spark, raw_dir, bronze_dir, name, args.run_id, log)

    log.info("ingest complete run_id=%s totals=%s", args.run_id, totals)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
