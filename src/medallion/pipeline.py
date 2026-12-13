"""End-to-end Bronze -> Silver -> Gold run."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from medallion import bronze, gold, quality, silver
from medallion.io import Storage


def get_spark(app_name: str = "medallion-case-study") -> SparkSession:
    """Local session; on Databricks the existing ``spark`` session is used instead."""
    return (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def run(spark: SparkSession, raw_dir: str, storage: Storage) -> dict:
    # Bronze
    b_customers = bronze.ingest_csv(spark, f"{raw_dir}/customers.csv")
    b_orders = bronze.ingest_csv(spark, f"{raw_dir}/orders.csv")
    storage.write(b_customers, "bronze", "customers")
    storage.write(b_orders, "bronze", "orders")

    # Silver
    s_customers = silver.clean_customers(storage.read(spark, "bronze", "customers"))
    s_orders, quarantine = silver.clean_orders(storage.read(spark, "bronze", "orders"))
    storage.write(s_customers, "silver", "customers")
    storage.write(s_orders, "silver", "orders")
    storage.write(quarantine, "silver", "orders_quarantine")

    s_orders = storage.read(spark, "silver", "orders")
    s_customers = storage.read(spark, "silver", "customers")
    quality.assert_all(
        [
            quality.not_empty(s_orders, "silver.orders"),
            quality.unique_key(s_orders, "order_id", "silver.orders"),
            quality.no_nulls(s_orders, ["order_id", "customer_id", "order_ts"], "silver.orders"),
            quality.non_negative(s_orders, "amount", "silver.orders"),
            quality.unique_key(s_customers, "customer_id", "silver.customers"),
        ]
    )

    # Gold
    g_daily = gold.daily_revenue(s_orders, s_customers)
    g_customers = gold.customer_summary(s_orders)
    storage.write(g_daily, "gold", "daily_revenue")
    storage.write(g_customers, "gold", "customer_summary")

    return {
        "bronze_orders": b_orders.count(),
        "silver_orders": s_orders.count(),
        "quarantined_orders": quarantine.count(),
        "gold_daily_rows": g_daily.count(),
        "gold_customers": g_customers.count(),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the local Medallion pipeline.")
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--out", default="output/lakehouse")
    parser.add_argument("--format", default="parquet", choices=["parquet", "delta"])
    args = parser.parse_args()

    spark = get_spark()
    print(run(spark, args.raw_dir, Storage(base_path=args.out, fmt=args.format)))
