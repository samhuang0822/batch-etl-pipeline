#!/usr/bin/env python3
"""Build gold analytics tables from silver fact_orders."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "spark"))

from lib.logging_utils import setup_logger  # noqa: E402
from lib.spark_session import get_spark  # noqa: E402


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Silver → gold analytics")
    p.add_argument("--silver-dir", default=os.getenv("SILVER_DIR", str(ROOT / "data" / "silver")))
    p.add_argument("--gold-dir", default=os.getenv("GOLD_DIR", str(ROOT / "data" / "gold")))
    p.add_argument("--log-dir", default=os.getenv("LOG_DIR", str(ROOT / "logs")))
    return p.parse_args()


def main() -> int:
    args = parse_args()
    log = setup_logger("build_analytics", args.log_dir)
    spark = get_spark("batch-build-analytics")
    silver = Path(args.silver_dir)
    gold = Path(args.gold_dir)
    gold.mkdir(parents=True, exist_ok=True)

    fact = spark.read.parquet(str(silver / "fact_orders")).filter(F.col("status") == "completed")

    daily_sales = (
        fact.withColumn("order_date", F.to_date("order_ts"))
        .groupBy("order_date", "channel", "currency")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.countDistinct("customer_id").alias("customers"),
            F.sum("quantity").alias("units"),
            F.round(F.sum("amount"), 2).alias("revenue"),
            F.round(F.avg("amount"), 2).alias("avg_order_value"),
        )
        .orderBy(F.col("order_date").desc())
    )

    category_perf = (
        fact.groupBy("category")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.round(F.sum("amount"), 2).alias("revenue"),
            F.round(F.sum("extended_price"), 2).alias("extended_revenue"),
            F.countDistinct("product_id").alias("products_sold"),
        )
        .orderBy(F.col("revenue").desc())
    )

    customer_ltv = (
        fact.groupBy("customer_id", "customer_city", "customer_country")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.round(F.sum("amount"), 2).alias("lifetime_revenue"),
            F.min("order_ts").alias("first_order_ts"),
            F.max("order_ts").alias("last_order_ts"),
        )
        .orderBy(F.col("lifetime_revenue").desc())
    )

    daily_sales.write.mode("overwrite").parquet(str(gold / "daily_sales"))
    category_perf.write.mode("overwrite").parquet(str(gold / "category_performance"))
    customer_ltv.write.mode("overwrite").parquet(str(gold / "customer_ltv"))

    # Also emit a compact CSV snapshot for quick inspection / demos
    (
        daily_sales.coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .csv(str(gold / "daily_sales_csv"))
    )

    log.info(
        "gold tables written daily_sales=%s category_performance=%s customer_ltv=%s",
        daily_sales.count(),
        category_perf.count(),
        customer_ltv.count(),
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
