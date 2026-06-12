"""Silver Layer — Data cleaning, validation, and enrichment."""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, to_timestamp, year, month, dayofmonth, hour,
    when, lit, trim, upper
)
from loguru import logger

VALID_TYPES = ["P2P", "CASH_IN", "CASH_OUT", "MERCHANT_PAYMENT", "BILL_PAYMENT"]


def get_spark(app: str = "YemenWallet-Silver") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app)
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def clean(df: DataFrame) -> DataFrame:
    initial = df.count()

    df = df.dropna(subset=["transaction_id", "sender_id", "receiver_id", "amount", "event_time"])
    df = df.dropDuplicates(["transaction_id"])
    df = df.filter(col("amount") > 0)
    df = df.filter(col("transaction_type").isin(VALID_TYPES))
    df = df.withColumn("event_time", to_timestamp(col("event_time")))
    df = df.filter(col("event_time").isNotNull())
    df = df.withColumn("city", upper(trim(col("city"))))

    final = df.count()
    dropped = initial - final
    logger.info(f"Cleaning: {initial:,} → {final:,} rows | Dropped: {dropped:,} ({dropped/max(initial,1)*100:.2f}%)")
    return df


def enrich(df: DataFrame) -> DataFrame:
    return (
        df
        .withColumn("transaction_year",  year(col("event_time")))
        .withColumn("transaction_month", month(col("event_time")))
        .withColumn("transaction_day",   dayofmonth(col("event_time")))
        .withColumn("transaction_hour",  hour(col("event_time")))
        .withColumn("is_peak_hour",
            when((hour(col("event_time")) >= 8) & (hour(col("event_time")) <= 22), lit(True))
            .otherwise(lit(False))
        )
        .withColumn("amount_band",
            when(col("amount") < 5_000,   lit("MICRO"))
            .when(col("amount") < 50_000,  lit("SMALL"))
            .when(col("amount") < 200_000, lit("MEDIUM"))
            .otherwise(lit("LARGE"))
        )
    )


def process_silver(bronze_path: str = "data/bronze/transactions",
                   silver_path: str = "data/silver/transactions"):
    spark = get_spark()
    df = spark.read.parquet(bronze_path)
    df = clean(df)
    df = enrich(df)
    df.write.mode("overwrite").partitionBy("transaction_year", "transaction_month").parquet(silver_path)
    logger.success(f"Silver written: {silver_path}")
    spark.stop()


if __name__ == "__main__":
    process_silver()
