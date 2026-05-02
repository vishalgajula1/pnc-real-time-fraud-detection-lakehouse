"""PySpark Structured Streaming fraud detection lakehouse job.

This job supports two sources:
1. File stream from producer/transaction_simulator.py for local demos.
2. Kafka/Event Hubs-compatible stream for cloud demos.

Outputs are Delta Lake tables organized as Bronze, Silver, and Gold.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from transformations.fraud_rules import apply_batch_fraud_rules, clean_transactions


TRANSACTION_SCHEMA = StructType(
    [
        StructField("user_id", StringType(), nullable=False),
        StructField("amount", DoubleType(), nullable=False),
        StructField("location", StringType(), nullable=False),
        StructField("timestamp", StringType(), nullable=False),
        StructField("merchant", StringType(), nullable=False),
    ]
)


def build_spark(app_name: str = "pnc-real-time-fraud-detection-lakehouse") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def read_file_stream(spark: SparkSession, input_dir: str):
    return spark.readStream.schema(TRANSACTION_SCHEMA).json(input_dir)


def read_kafka_stream(spark: SparkSession, bootstrap_servers: str, topic: str):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
    )
    return raw.select(F.from_json(F.col("value").cast("string"), TRANSACTION_SCHEMA).alias("payload")).select("payload.*")


def append_delta(df, path: Path) -> None:
    df.write.format("delta").mode("append").save(str(path))


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the fraud detection Structured Streaming job.")
    parser.add_argument("--source", choices=["file", "kafka"], default="file")
    parser.add_argument("--input-dir", default="storage/delta_tables/incoming")
    parser.add_argument("--bootstrap-servers", help="Kafka/Event Hubs bootstrap server.")
    parser.add_argument("--topic", default="credit-card-transactions")
    parser.add_argument("--storage-root", default="storage/delta_tables")
    args = parser.parse_args()

    spark = build_spark()
    storage_root = Path(args.storage_root)
    checkpoint_root = storage_root / "_checkpoints"

    bronze_path = storage_root / "bronze_transactions"
    silver_path = storage_root / "silver_transactions"
    gold_path = storage_root / "gold_fraud_alerts"

    if args.source == "kafka":
        if not args.bootstrap_servers:
            raise ValueError("--bootstrap-servers is required when --source kafka")
        raw_transactions = read_kafka_stream(spark, args.bootstrap_servers, args.topic)
    else:
        raw_transactions = read_file_stream(spark, args.input_dir)

    def process_microbatch(batch_df, batch_id: int) -> None:
        if batch_df.isEmpty():
            return

        bronze_batch = batch_df.withColumn("ingested_at", F.current_timestamp()).withColumn("batch_id", F.lit(batch_id))
        append_delta(bronze_batch, bronze_path)

        silver_batch = clean_transactions(bronze_batch).withColumn("batch_id", F.lit(batch_id))
        append_delta(silver_batch, silver_path)

        silver_history = spark.read.format("delta").load(str(silver_path))
        fraud_alerts = (
            apply_batch_fraud_rules(silver_history)
            .join(
                silver_batch.select("user_id", "event_time", "merchant").dropDuplicates(),
                on=["user_id", "event_time", "merchant"],
                how="inner",
            )
            .withColumn("alert_created_at", F.current_timestamp())
            .withColumn("batch_id", F.lit(batch_id))
        )

        append_delta(fraud_alerts, gold_path)

    query = (
        raw_transactions.writeStream.foreachBatch(process_microbatch)
        .option("checkpointLocation", str(checkpoint_root / "main_stream"))
        .queryName("fraud_detection_bronze_silver_gold")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
