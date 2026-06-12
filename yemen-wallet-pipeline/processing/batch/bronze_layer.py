"""Bronze Layer — Raw ingestion from CSV to Parquet (no transformation)."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit, input_file_name
from loguru import logger
import os


def get_spark(app: str = "YemenWallet-Bronze") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app)
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def ingest_to_bronze(input_path: str = "data/raw/transactions/*.csv",
                     output_path: str = "data/bronze/transactions"):
    spark = get_spark()
    logger.info(f"Bronze: reading from {input_path}")

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(input_path)
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file", input_file_name())
        .withColumn("layer", lit("bronze"))
    )

    count = df.count()
    logger.info(f"Bronze record count: {count:,}")

    df.write.mode("append").partitionBy("city").parquet(output_path)
    logger.success(f"Bronze written to: {output_path}")
    spark.stop()


if __name__ == "__main__":
    ingest_to_bronze()
