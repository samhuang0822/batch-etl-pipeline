#!/usr/bin/env python3
"""Data quality checks over silver/gold layers. Exits non-zero on failure."""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "spark"))

from lib.logging_utils import setup_logger  # noqa: E402
from lib.spark_session import get_spark  # noqa: E402


@dataclass
class CheckResult:
    name: str
    passed: bool
    details: str


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run batch DQ checks")
    p.add_argument("--silver-dir", default=os.getenv("SILVER_DIR", str(ROOT / "data" / "silver")))
    p.add_argument("--gold-dir", default=os.getenv("GOLD_DIR", str(ROOT / "data" / "gold")))
    p.add_argument("--log-dir", default=os.getenv("LOG_DIR", str(ROOT / "logs")))
    p.add_argument(
        "--report-path",
        default=os.getenv("DQ_REPORT_PATH", str(ROOT / "logs" / "dq_report.json")),
    )
    return p.parse_args()


def check_not_empty(df, name: str) -> CheckResult:
    n = df.count()
    return CheckResult(name=f"{name}_not_empty", passed=n > 0, details=f"rows={n}")


def check_unique(df, cols: list[str], name: str) -> CheckResult:
    total = df.count()
    distinct = df.select(*cols).distinct().count()
    return CheckResult(
        name=f"{name}_unique_{'_'.join(cols)}",
        passed=total == distinct,
        details=f"total={total} distinct={distinct}",
    )


def check_null_rate(df, col: str, max_rate: float, name: str) -> CheckResult:
    total = df.count()
    nulls = df.filter(F.col(col).isNull() | (F.trim(F.col(col).cast("string")) == "")).count()
    rate = (nulls / total) if total else 1.0
    return CheckResult(
        name=f"{name}_null_rate_{col}",
        passed=rate <= max_rate,
        details=f"nulls={nulls} total={total} rate={rate:.4f} max={max_rate}",
    )


def check_non_negative(df, col: str, name: str) -> CheckResult:
    bad = df.filter(F.col(col) < 0).count()
    return CheckResult(name=f"{name}_{col}_non_negative", passed=bad == 0, details=f"bad_rows={bad}")


def check_referential(fact, dim, fact_key: str, dim_key: str, name: str) -> CheckResult:
    orphans = (
        fact.join(dim, fact[fact_key] == dim[dim_key], "left_anti").select(fact_key).distinct().count()
    )
    return CheckResult(
        name=f"{name}_fk_{fact_key}",
        passed=orphans == 0,
        details=f"orphan_keys={orphans}",
    )


def main() -> int:
    args = parse_args()
    log = setup_logger("data_quality", args.log_dir)
    spark = get_spark("batch-data-quality")
    silver = Path(args.silver_dir)
    gold = Path(args.gold_dir)

    customers = spark.read.parquet(str(silver / "dim_customers"))
    products = spark.read.parquet(str(silver / "dim_products"))
    fact = spark.read.parquet(str(silver / "fact_orders"))
    daily = spark.read.parquet(str(gold / "daily_sales"))
    ltv = spark.read.parquet(str(gold / "customer_ltv"))

    results = [
        check_not_empty(customers, "dim_customers"),
        check_not_empty(products, "dim_products"),
        check_not_empty(fact, "fact_orders"),
        check_not_empty(daily, "daily_sales"),
        check_unique(customers, ["customer_id"], "dim_customers"),
        check_unique(products, ["product_id"], "dim_products"),
        check_unique(fact, ["order_id"], "fact_orders"),
        check_null_rate(fact, "customer_email", 0.0, "fact_orders"),
        check_null_rate(fact, "order_ts", 0.0, "fact_orders"),
        check_non_negative(fact, "amount", "fact_orders"),
        check_non_negative(fact, "quantity", "fact_orders"),
        check_referential(fact, customers, "customer_id", "customer_id", "fact_orders"),
        check_referential(fact, products, "product_id", "product_id", "fact_orders"),
        check_non_negative(ltv, "lifetime_revenue", "customer_ltv"),
    ]

    failed = [r for r in results if not r.passed]
    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "passed": len(failed) == 0,
        "total_checks": len(results),
        "failed_checks": len(failed),
        "results": [asdict(r) for r in results],
    }
    report_path = Path(args.report_path)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")

    for r in results:
        level = log.info if r.passed else log.error
        level("%s | %s | %s", "PASS" if r.passed else "FAIL", r.name, r.details)

    spark.stop()
    if failed:
        log.error("DQ failed (%s checks). report=%s", len(failed), report_path)
        return 1

    log.info("DQ passed. report=%s", report_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
