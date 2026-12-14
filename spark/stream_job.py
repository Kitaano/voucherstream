"""VoucherStream: Debezium topics in Kafka -> BigQuery.

Query 1 (raw):   every CDC event -> voucher_raw.cdc_events
Query 2 (fraud): payments -> 5-minute windows per user -> voucher_marts.fraud_alerts
"""
import os

import pyspark
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

PROJECT = os.environ.get("GCP_PROJECT_ID", "")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
CREDS = os.environ.get("GCP_CREDENTIALS_FILE", "/opt/keys/sa.json")
CHECKPOINT = os.environ.get("CHECKPOINT_DIR", "/opt/checkpoints")
RAW_TABLE = f"{PROJECT}.voucher_raw.cdc_events"
FRAUD_TABLE = f"{PROJECT}.voucher_marts.fraud_alerts"

# The Debezium envelope. "before"/"after" are StringType on purpose:
# Spark keeps the nested JSON object as raw text, so one schema fits every table.
ENVELOPE = T.StructType([
    T.StructField("before", T.StringType()),
    T.StructField("after", T.StringType()),
    T.StructField("op", T.StringType()),
    T.StructField("ts_ms", T.LongType()),
    T.StructField("source", T.StructType([
        T.StructField("table", T.StringType()),
        T.StructField("lsn", T.LongType()),
    ])),
])

PAYMENT = T.StructType([
    T.StructField("payment_id", T.LongType()),
    T.StructField("user_id", T.LongType()),
    T.StructField("amount", T.StringType()),   # Debezium sends NUMERIC as a string
    T.StructField("status", T.StringType()),
    T.StructField("created_at", T.StringType()),
])


def parse_events(kafka_df: DataFrame) -> DataFrame:
    """Kafka rows -> one flat row per CDC event."""
    return (
        kafka_df
        .where(F.col("value").isNotNull())  # skip tombstone messages
        .select(
            F.col("topic"),
            F.col("partition").cast("long").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_ts"),
            F.from_json(F.col("value").cast("string"), ENVELOPE).alias("e"),
        )
        .select(
            "topic", "kafka_partition", "kafka_offset", "kafka_ts",
            F.col("e.source.table").alias("table_name"),
            F.col("e.op").alias("op"),
            F.col("e.source.lsn").alias("lsn"),
            F.col("e.ts_ms").alias("debezium_ts_ms"),
            F.col("e.before").alias("before_json"),
            F.col("e.after").alias("after_json"),
            F.current_timestamp().alias("ingested_at"),
        )
    )


def fraud_alerts(events: DataFrame) -> DataFrame:
    """Flag users with 5+ payments, or 3+ failed payments, in a 5-minute window."""
    payments = (
        events
        .where((F.col("table_name") == "payments") & F.col("op").isin("c", "r"))
        .select(F.from_json("after_json", PAYMENT).alias("p"))
        .select("p.*")
        .withColumn("event_time", F.to_timestamp("created_at"))
        .withColumn("amount", F.col("amount").cast("decimal(12,2)"))
    )
    return (
        payments
        .withWatermark("event_time", "2 minutes")  # wait up to 2 min for late events
        .groupBy(F.window("event_time", "5 minutes"), "user_id")
        .agg(
            F.count("*").alias("payment_count"),
            F.sum(F.when(F.col("status") == "FAILED", 1).otherwise(0)).alias("failed_count"),
            F.sum("amount").alias("total_amount"),
        )
        .where((F.col("payment_count") >= 5) | (F.col("failed_count") >= 3))
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "user_id",
            F.when(F.col("failed_count") >= 3, "FAILED_PAYMENT_BURST")
             .otherwise("HIGH_VELOCITY").alias("rule"),
            F.col("payment_count").cast("long").alias("payment_count"),
            F.col("failed_count").cast("long").alias("failed_count"),
            F.col("total_amount").cast("decimal(12,2)").alias("total_amount"),
            F.current_timestamp().alias("detected_at"),
        )
    )


def write_to_bigquery(table: str):
    """Returns a foreachBatch function that appends each micro-batch to `table`."""
    def _write(batch_df: DataFrame, batch_id: int) -> None:
        batch_df.persist()
        rows = batch_df.count()
        if rows > 0:
            (batch_df.write.format("bigquery")
             .option("table", table)
             .option("parentProject", PROJECT)
             .option("credentialsFile", CREDS)
             .option("writeMethod", "direct")  # BigQuery Storage Write API
             .mode("append")
             .save())
        print(f"[{table.split('.')[-1]}] batch {batch_id}: {rows} rows")
        batch_df.unpersist()
    return _write


def main() -> None:
    packages = ",".join([
        f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}",
        "com.google.cloud.spark:spark-4.0-bigquery:0.46.2",
    ])
    spark = (
        SparkSession.builder.appName("voucherstream")
        .master("local[*]")
        .config("spark.jars.packages", packages)
        .config("spark.jars.ivy", "/opt/ivy")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribePattern", r"voucher\.public\..*")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    events = parse_events(kafka_df)

    (events.writeStream
     .foreachBatch(write_to_bigquery(RAW_TABLE))
     .option("checkpointLocation", f"{CHECKPOINT}/raw")
     .trigger(processingTime="30 seconds")
     .start())

    (fraud_alerts(events).writeStream
     .outputMode("append")  # a window is written once, after the watermark passes it
     .foreachBatch(write_to_bigquery(FRAUD_TABLE))
     .option("checkpointLocation", f"{CHECKPOINT}/fraud")
     .trigger(processingTime="30 seconds")
     .start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
