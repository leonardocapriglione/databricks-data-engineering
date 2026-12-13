"""Gold layer: business-ready aggregates."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def daily_revenue(orders: DataFrame, customers: DataFrame) -> DataFrame:
    """Revenue per day and country. Only completed orders count as revenue."""
    joined = orders.join(customers.select("customer_id", "country"), "customer_id", "left")
    return (
        joined.groupBy("order_date", "country")
        .agg(
            F.count("*").alias("orders"),
            F.sum(F.when(F.col("status") == "completed", F.col("amount")).otherwise(0.0)).alias("revenue"),
            F.sum(F.when(F.col("status") == "cancelled", 1).otherwise(0)).alias("cancelled_orders"),
        )
        .orderBy("order_date", "country")
    )


def customer_summary(orders: DataFrame) -> DataFrame:
    """Per-customer lifetime value based on completed orders."""
    completed = orders.filter(F.col("status") == "completed")
    return completed.groupBy("customer_id").agg(
        F.count("*").alias("completed_orders"),
        F.round(F.sum("amount"), 2).alias("lifetime_value"),
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date"),
    )
