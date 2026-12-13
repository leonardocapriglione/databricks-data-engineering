"""Silver layer: typed, deduplicated, validated data + a quarantine table."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

ALLOWED_STATUSES = ["completed", "cancelled", "refunded", "pending"]
TS_FORMAT = "yyyy-MM-dd HH:mm:ss"


def clean_customers(bronze: DataFrame) -> DataFrame:
    typed = (
        bronze.withColumn("email", F.lower(F.trim("email")))
        .withColumn("signup_date", F.expr("try_to_timestamp(signup_date, 'yyyy-MM-dd')").cast("date"))
        .withColumn("updated_at", F.expr(f"try_to_timestamp(updated_at, '{TS_FORMAT}')"))
        .filter(F.col("customer_id").isNotNull())
    )
    latest = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())
    return (
        typed.withColumn("_rn", F.row_number().over(latest))
        .filter("_rn = 1")
        .drop("_rn")
        .select("customer_id", "email", "country", "signup_date", "updated_at")
    )


def clean_orders(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return ``(valid_orders, quarantined_orders)``."""
    typed = (
        # try_* variants return NULL instead of failing, which is required under ANSI mode.
        bronze.withColumn("order_ts_parsed", F.expr(f"try_to_timestamp(order_ts, '{TS_FORMAT}')"))
        .withColumn("amount_num", F.expr("try_cast(amount AS double)"))
        .withColumn("updated_at_ts", F.expr(f"try_to_timestamp(updated_at, '{TS_FORMAT}')"))
    )

    reject_reason = (
        F.when(F.col("order_id").isNull() | (F.trim("order_id") == ""), "missing_order_id")
        .when(F.col("customer_id").isNull() | (F.trim("customer_id") == ""), "missing_customer_id")
        .when(F.col("order_ts_parsed").isNull(), "invalid_timestamp")
        .when(F.col("amount_num").isNull() | (F.col("amount_num") < 0), "invalid_amount")
        .when(~F.col("status").isin(ALLOWED_STATUSES), "invalid_status")
    )
    flagged = typed.withColumn("reject_reason", reject_reason)

    quarantine = flagged.filter(F.col("reject_reason").isNotNull()).select(
        "order_id", "customer_id", "order_ts", "status", "amount", "reject_reason", "_source_file"
    )

    latest = Window.partitionBy("order_id").orderBy(
        F.col("updated_at_ts").desc(), F.col("_ingested_at").desc()
    )
    valid = (
        flagged.filter(F.col("reject_reason").isNull())
        .withColumn("_rn", F.row_number().over(latest))
        .filter("_rn = 1")
        .select(
            "order_id",
            "customer_id",
            F.col("order_ts_parsed").alias("order_ts"),
            F.to_date("order_ts_parsed").alias("order_date"),
            "status",
            F.col("amount_num").alias("amount"),
            "currency",
            F.col("updated_at_ts").alias("updated_at"),
        )
    )
    return valid, quarantine
