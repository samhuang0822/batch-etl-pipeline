#!/usr/bin/env python3
"""Clean, dedupe, and join bronze tables into silver fact/dim tables."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "spark"))

from lib.logging_utils import setup_logger  # noqa: E402
from lib.spark_session import get_spark  # noqa: E402


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Bronze → silver transforms")
    p.add_argument("--bronze-dir", default=os.getenv("BRONZE_DIR", str(ROOT / "data" / "bronze")))
    p.add_argument("--silver-dir", default=os.getenv("SILVER_DIR", str(ROOT / "data" / "silver")))
    p.add_argument("--log-dir", default=os.getenv("LOG_DIR", str(ROOT / "logs")))
    return p.parse_args()


def normalize_customer_id(col):
    return F.upper(F.trim(col))


def parse_flexible_ts(col):
    return F.coalesce(
        F.to_timestamp(col),
        F.to_timestamp(col, "dd/MM/yyyy HH:mm"),
        F.to_timestamp(col, "yyyy/MM/dd"),
        F.to_timestamp(col, "dd/MM/yyyy"),
    )


def dedupe(df: DataFrame, keys: list[str], order_col: str) -> DataFrame:
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last(), F.col("_row_hash"))
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def clean_customers(df: DataFrame) -> DataFrame:
    cleaned = (
        df.withColumn("customer_id", normalize_customer_id("customer_id"))
        .withColumn("email", F.lower(F.trim("email")))
        .withColumn("full_name", F.trim("full_name"))
        .withColumn("city", F.initcap(F.trim("city")))
        .withColumn(
            "country",
            F.when(F.upper(F.trim("country")).isin("UK", "GB"), F.lit("GB")).otherwise(
                F.upper(F.trim("country"))
            ),
        )
        .withColumn("signup_date", F.to_date("signup_date"))
        .filter(F.col("customer_id").isNotNull() & (F.col("customer_id") != ""))
        .filter(F.col("email").contains("@"))
    )
    return dedupe(cleaned, ["customer_id"], "_ingest_ts")


def clean_products(df: DataFrame) -> DataFrame:
    cleaned = (
        df.withColumn("product_id", F.upper(F.trim("product_id")))
        .withColumn("product_name", F.regexp_replace(F.trim("product_name"), r"!+$", ""))
        .withColumn("category", F.lower(F.trim("category")))
        .withColumn("unit_price", F.col("unit_price").cast("double"))
        .withColumn(
            "is_active",
            F.when(F.lower(F.trim("active")).isin("true", "1", "yes"), F.lit(True))
            .when(F.lower(F.trim("active")).isin("false", "0", "no"), F.lit(False))
            .otherwise(F.lit(None)),
        )
        .filter(F.col("product_id").isNotNull())
        .filter(F.col("unit_price").isNotNull() & (F.col("unit_price") > 0))
        .drop("active")
    )
    return dedupe(cleaned, ["product_id"], "_ingest_ts")


def clean_orders(df: DataFrame) -> DataFrame:
    cleaned = (
        df.withColumn("order_id", F.upper(F.trim("order_id")))
        .withColumn("customer_id", normalize_customer_id("customer_id"))
        .withColumn("product_id", F.upper(F.trim("product_id")))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("amount", F.col("amount").cast("double"))
        .withColumn("order_ts", parse_flexible_ts("order_ts"))
        .withColumn("status", F.lower(F.trim("status")))
        .withColumn("currency", F.upper(F.trim("currency")))
        .withColumn(
            "currency",
            F.when(F.col("currency") == "UKP", F.lit("GBP")).otherwise(F.col("currency")),
        )
        .withColumn("channel", F.lower(F.trim("channel")))
        .filter(F.col("order_id").isNotNull())
        .filter(F.col("quantity").isNotNull() & (F.col("quantity") > 0))
        .filter(F.col("amount").isNotNull() & (F.col("amount") >= 0))
        .filter(F.col("order_ts").isNotNull())
        .filter(F.col("status").isin("completed", "pending", "cancelled", "refunded"))
    )
    return dedupe(cleaned, ["order_id"], "_ingest_ts")


def build_fact_orders(orders: DataFrame, customers: DataFrame, products: DataFrame) -> DataFrame:
    return (
        orders.alias("o")
        .join(customers.alias("c"), on="customer_id", how="inner")
        .join(products.alias("p"), on="product_id", how="inner")
        .select(
            F.col("o.order_id"),
            F.col("o.customer_id"),
            F.col("o.product_id"),
            F.col("o.quantity"),
            F.col("o.amount"),
            F.col("o.order_ts"),
            F.col("o.status"),
            F.col("o.currency"),
            F.col("o.channel"),
            F.col("c.email").alias("customer_email"),
            F.col("c.city").alias("customer_city"),
            F.col("c.country").alias("customer_country"),
            F.col("p.product_name"),
            F.col("p.category"),
            F.col("p.unit_price"),
            (F.col("o.quantity") * F.col("p.unit_price")).alias("extended_price"),
            F.current_timestamp().alias("_silver_ts"),
        )
    )


def main() -> int:
    args = parse_args()
    log = setup_logger("transform_silver", args.log_dir)
    spark = get_spark("batch-transform-silver")
    bronze = Path(args.bronze_dir)
    silver = Path(args.silver_dir)
    silver.mkdir(parents=True, exist_ok=True)

    customers = clean_customers(spark.read.parquet(str(bronze / "customers")))
    products = clean_products(spark.read.parquet(str(bronze / "products")))
    orders = clean_orders(spark.read.parquet(str(bronze / "orders")))
    fact = build_fact_orders(orders, customers, products)

    customers.write.mode("overwrite").parquet(str(silver / "dim_customers"))
    products.write.mode("overwrite").parquet(str(silver / "dim_products"))
    orders.write.mode("overwrite").parquet(str(silver / "orders_cleaned"))
    fact.write.mode("overwrite").parquet(str(silver / "fact_orders"))

    log.info(
        "silver written customers=%s products=%s orders=%s fact_orders=%s",
        customers.count(),
        products.count(),
        orders.count(),
        fact.count(),
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
