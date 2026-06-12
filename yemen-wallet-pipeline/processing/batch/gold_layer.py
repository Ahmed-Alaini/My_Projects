"""Gold Layer — Aggregated analytical tables for dashboards."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as _sum, count, avg, max as _max,
    round as _round
)
from loguru import logger


def get_spark(app: str = "YemenWallet-Gold") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def build_gold(silver_path: str = "data/silver/transactions",
               gold_base: str   = "data/gold"):
    spark = get_spark()
    df    = spark.read.parquet(silver_path)

    # ── Gold 1: Daily City Summary ──────────────────────────────────────────
    (
        df.groupBy("transaction_year", "transaction_month", "transaction_day", "city")
        .agg(
            count("transaction_id").alias("total_transactions"),
            _sum("amount").alias("total_amount"),
            _round(avg("amount"), 2).alias("avg_amount"),
            _max("amount").alias("max_amount"),
        )
        .write.mode("overwrite")
        .parquet(f"{gold_base}/daily_city_summary")
    )
    logger.success("Gold ✅ daily_city_summary")

    # ── Gold 2: Hourly Volume ───────────────────────────────────────────────
    (
        df.groupBy("transaction_year", "transaction_month", "transaction_day", "transaction_hour")
        .agg(
            count("transaction_id").alias("tx_count"),
            _sum("amount").alias("total_amount"),
        )
        .write.mode("overwrite")
        .parquet(f"{gold_base}/hourly_volume")
    )
    logger.success("Gold ✅ hourly_volume")

    # ── Gold 3: Transaction Type Breakdown ─────────────────────────────────
    (
        df.groupBy("transaction_type", "city")
        .agg(
            count("transaction_id").alias("tx_count"),
            _sum("amount").alias("total_amount"),
            _round(avg("amount"), 2).alias("avg_amount"),
        )
        .write.mode("overwrite")
        .parquet(f"{gold_base}/type_breakdown")
    )
    logger.success("Gold ✅ type_breakdown")

    # ── Gold 4: Peak vs Normal ──────────────────────────────────────────────
    (
        df.groupBy("peak_season_flag")
        .agg(
            count("transaction_id").alias("tx_count"),
            _sum("amount").alias("total_amount"),
            _round(avg("amount"), 2).alias("avg_amount"),
        )
        .write.mode("overwrite")
        .parquet(f"{gold_base}/peak_vs_normal")
    )
    logger.success("Gold ✅ peak_vs_normal")

    # ── Gold 5: Top Agents ──────────────────────────────────────────────────
    (
        df.filter(col("agent_id").isNotNull())
        .groupBy("agent_id", "city")
        .agg(
            count("transaction_id").alias("tx_count"),
            _sum("amount").alias("total_volume"),
        )
        .write.mode("overwrite")
        .parquet(f"{gold_base}/agent_performance")
    )
    logger.success("Gold ✅ agent_performance")

    spark.stop()
    logger.success("Gold layer complete.")


if __name__ == "__main__":
    build_gold()
