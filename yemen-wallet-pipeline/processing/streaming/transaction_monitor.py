"""
Spark Structured Streaming — Transaction Monitor
Reads from wallet.transactions Kafka topic,
applies watermarking, and computes 1-minute windowed stats.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count, avg, sum as _sum
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    BooleanType, IntegerType, TimestampType
)

SCHEMA = StructType([
    StructField("transaction_id",           StringType(),  True),
    StructField("sender_id",                IntegerType(), True),
    StructField("receiver_id",              IntegerType(), True),
    StructField("agent_id",                 IntegerType(), True),
    StructField("amount",                   DoubleType(),  True),
    StructField("transaction_type",         StringType(),  True),
    StructField("city",                     StringType(),  True),
    StructField("event_time",               StringType(),  True),
    StructField("processing_delay_minutes", IntegerType(), True),
    StructField("peak_season_flag",         BooleanType(), True),
    StructField("status",                   StringType(),  True),
])

# Internal broker addresses (for running inside Docker on itvdelabnw network)
KAFKA_BROKERS = "kafka1:19092,kafka2:19093,kafka3:19094"
TOPIC         = "wallet.transactions"


def run():
    spark = (
        SparkSession.builder
        .appName("YemenWallet-StreamMonitor")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw
        .select(from_json(col("value").cast("string"), SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("event_time", col("event_time").cast(TimestampType()))
    )

    # ── Watermarking: tolerate late arrivals up to 10 minutes ─────────────
    # Models Yemen connectivity delays — late events still included in windows
    with_wm = parsed.withWatermark("event_time", "10 minutes")

    # ── 1-minute tumbling window by city ──────────────────────────────────
    agg = (
        with_wm
        .groupBy(window(col("event_time"), "1 minute"), col("city"))
        .agg(
            count("transaction_id").alias("tx_count"),
            _sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount")
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "city", "tx_count", "total_amount", "avg_amount"
        )
    )

    query = (
        agg.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", False)
        .option("numRows", 20)
        .trigger(processingTime="30 seconds")
        .start()
    )

    print("🔴 Transaction monitor running. Press Ctrl+C to stop.")
    query.awaitTermination()


if __name__ == "__main__":
    run()
