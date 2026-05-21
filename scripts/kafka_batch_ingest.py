"""
kafka_batch_ingest.py
Batch ingestion of Kafka messages into the Bronze Delta Lake layer.
Uses spark.read (batch mode) instead of readStream to process all
existing messages regardless of prior checkpoint state.
"""

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    LongType
)
import logging
import sys

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_TOPIC = "financial_data"
OUTPUT_PATH_BRONZE = "/data/bronze/financial_data"

KAFKA_MESSAGE_SCHEMA = StructType([
    StructField("timestamp", StringType(), True),
    StructField("symbol", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("volume", LongType(), True),
    StructField("bid_ask_spread", DoubleType(), True),
    StructField("prev_close", DoubleType(), True),
    StructField("open", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("pe_ratio", DoubleType(), True),
    StructField("market_cap", StringType(), True)
])

def main():
    logger.info("=" * 60)
    logger.info("KAFKA BATCH INGEST → BRONZE STARTED")
    logger.info("=" * 60)

    spark = SparkSession.builder \
        .appName("KafkaBatchIngest") \
        .master("spark://spark-master:7077") \
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
                "io.delta:delta-spark_2.12:3.1.0") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try:
        # Batch read from Kafka — reads ALL existing messages (earliest→latest)
        logger.info(f"📥 Reading from Kafka topic '{KAFKA_TOPIC}' (batch mode, earliest offsets)...")
        raw_df = spark.read \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
            .option("subscribe", KAFKA_TOPIC) \
            .option("startingOffsets", "earliest") \
            .option("endingOffsets", "latest") \
            .option("failOnDataLoss", "false") \
            .load()

        msg_count = raw_df.count()
        logger.info(f"✅ Read {msg_count} raw messages from Kafka")

        if msg_count == 0:
            logger.warning("⚠️ No messages in Kafka topic. Is the producer running?")
            spark.stop()
            sys.exit(0)

        # Parse JSON payload
        logger.info("🔄 Parsing JSON payloads...")
        parsed_df = raw_df.select(
            F.from_json(
                F.col("value").cast("string"),
                KAFKA_MESSAGE_SCHEMA
            ).alias("data")
        ).select("data.*")

        # Filter out nulls (malformed messages)
        parsed_df = parsed_df.filter(F.col("symbol").isNotNull())

        # Add metadata
        enriched_df = parsed_df \
            .withColumn("processing_timestamp", F.current_timestamp()) \
            .withColumn("batch_id", F.date_format(F.current_timestamp(), "yyyyMMdd_HHmmss")) \
            .withColumn("source_system", F.lit("kafka")) \
            .withColumn("data_version", F.lit("1.0")) \
            .withColumn("is_valid",
                (F.col("price") > 0) &
                (F.col("volume") > 0) &
                F.col("symbol").isNotNull() &
                F.col("timestamp").isNotNull()
            ) \
            .withColumn("validation_message",
                F.when(F.col("is_valid"), F.lit("PASS")).otherwise(F.lit("FAIL"))
            )

        valid_count = enriched_df.filter(F.col("is_valid")).count()
        logger.info(f"✅ {valid_count}/{msg_count} records passed validation")

        # Write to Bronze Delta Lake (overwrite to avoid duplicates from reruns)
        logger.info(f"💾 Writing {valid_count} valid records to Bronze: {OUTPUT_PATH_BRONZE}")
        enriched_df.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .save(OUTPUT_PATH_BRONZE)

        # Verify
        written = spark.read.format("delta").load(OUTPUT_PATH_BRONZE).count()
        logger.info(f"✅ Verified: {written} records in Bronze Delta Lake")

        logger.info("=" * 60)
        logger.info("✅ KAFKA BATCH INGEST COMPLETED SUCCESSFULLY")
        logger.info("=" * 60)

    except Exception as e:
        logger.error(f"❌ Ingestion failed: {str(e)}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
