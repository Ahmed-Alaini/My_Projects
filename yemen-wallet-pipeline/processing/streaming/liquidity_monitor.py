"""
Spark Structured Streaming — Liquidity Monitor
Reads agent balance events, detects low-liquidity agents,
and publishes alerts to the wallet.liquidity_alerts Kafka topic.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_json, struct, lit, when
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)

AGENT_SCHEMA = StructType([
    StructField("agent_id",         IntegerType(), True),
    StructField("city",             StringType(),  True),
    StructField("cash_balance",     DoubleType(),  True),
    StructField("previous_balance", DoubleType(),  True),
    StructField("timestamp",        StringType(),  True),
])

KAFKA_BROKERS         = "kafka1:19092,kafka2:19093,kafka3:19094"
TOPIC_IN              = "wallet.agent_events"
TOPIC_ALERTS          = "wallet.liquidity_alerts"
CHECKPOINT_DIR        = "data/checkpoints/liquidity"
LOW_LIQUIDITY_YER     = 100_000


def run():
    spark = (
        SparkSession.builder
        .appName("YemenWallet-LiquidityMonitor")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", TOPIC_IN)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw
        .select(from_json(col("value").cast("string"), AGENT_SCHEMA).alias("d"))
        .select("d.*")
    )

    # Flag agents below thresholds
    flagged = (
        parsed
        .withColumn(
            "liquidity_status",
            when(col("cash_balance") < LOW_LIQUIDITY_YER,       lit("LOW_LIQUIDITY"))
            .when(col("cash_balance") < LOW_LIQUIDITY_YER * 2,  lit("WARNING"))
            .otherwise(lit("OK"))
        )
        .filter(col("liquidity_status") != "OK")
    )

    # Publish alerts back to Kafka
    alert_stream = flagged.select(
        col("agent_id").cast("string").alias("key"),
        to_json(struct("agent_id", "city", "cash_balance", "liquidity_status")).alias("value")
    )

    query = (
        alert_stream.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("topic", TOPIC_ALERTS)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("🔴 Liquidity monitor running. Alerts → wallet.liquidity_alerts. Ctrl+C to stop.")
    query.awaitTermination()


if __name__ == "__main__":
    run()
