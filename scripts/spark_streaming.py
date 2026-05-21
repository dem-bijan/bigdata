"""
Spark Streaming Job
Consumes financial data from Kafka and writes to DeltaLake
"""

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, 
    LongType, TimestampType
)
import logging
import sys

# ============================================
# Logging Setup
# ============================================
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ============================================
# Configuration
# ============================================
KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_TOPIC = "financial_data"
CHECKPOINT_LOCATION = "/tmp/spark_checkpoint"
OUTPUT_PATH_BRONZE = "/data/bronze/financial_data"

# ============================================
# Spark Session Setup
# ============================================
def create_spark_session():
    """Create Spark session with necessary libraries"""
    try:
        spark = SparkSession.builder \
            .appName("FinancialStreamingApp") \
            .master("spark://spark-master:7077") \
            .config("spark.jars.packages", 
                   "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,io.delta:delta-core_2.12:2.4.0") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
            .config("spark.sql.streaming.schemaInference", "true") \
            .config("spark.streaming.kafka.maxRatePerPartition", "1000") \
            .config("spark.executor.memory", "1g") \
            .config("spark.executor.cores", "2") \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("INFO")
        logger.info("✅ Spark session created successfully")
        return spark
    
    except Exception as e:
        logger.error(f"❌ Failed to create Spark session: {str(e)}")
        raise

# ============================================
# Schema Definition
# ============================================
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

# ============================================
# Data Processing Functions
# ============================================
def read_kafka_stream(spark):
    """Read streaming data from Kafka"""
    logger.info(f"📥 Connecting to Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    logger.info(f"📥 Topic: {KAFKA_TOPIC}")
    
    try:
        df = spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
            .option("subscribe", KAFKA_TOPIC) \
            .option("startingOffsets", "latest") \
            .option("failOnDataLoss", "false") \
            .option("kafkaConsumer.pollTimeoutMs", "10000") \
            .load()
        
        logger.info("✅ Connected to Kafka stream")
        return df
    
    except Exception as e:
        logger.error(f"❌ Failed to connect to Kafka: {str(e)}")
        raise

def parse_json_payload(df):
    """Parse JSON payload from Kafka messages"""
    logger.info("🔄 Parsing JSON payloads...")
    
    try:
        # Parse JSON value
        parsed_df = df.select(
            F.from_json(
                F.col("value").cast("string"),
                KAFKA_MESSAGE_SCHEMA
            ).alias("data")
        ).select("data.*")
        
        logger.info("✅ JSON parsing successful")
        return parsed_df
    
    except Exception as e:
        logger.error(f"❌ Failed to parse JSON: {str(e)}")
        raise

def add_processing_metadata(df):
    """Add metadata columns for data lineage"""
    logger.info("🔖 Adding processing metadata...")
    
    enhanced_df = df.withColumn(
        "processing_timestamp",
        F.current_timestamp()
    ).withColumn(
        "batch_id",
        F.date_format(F.current_timestamp(), "yyyyMMdd_HHmmss")
    ).withColumn(
        "source_system",
        F.lit("kafka")
    ).withColumn(
        "data_version",
        F.lit("1.0")
    )
    
    return enhanced_df

def validate_data(df):
    """Add data quality validation columns"""
    logger.info("✔️ Adding data quality checks...")
    
    validated_df = df.withColumn(
        "is_valid",
        (
            (F.col("price") > 0) &
            (F.col("volume") > 0) &
            (F.col("symbol").isNotNull()) &
            (F.col("timestamp").isNotNull())
        )
    ).withColumn(
        "validation_message",
        F.when(F.col("is_valid"), F.lit("PASS"))
         .otherwise(F.lit("FAIL"))
    )
    
    return validated_df

def write_to_delta_lake(df):
    """Write streaming data to DeltaLake"""
    logger.info(f"💾 Writing to DeltaLake: {OUTPUT_PATH_BRONZE}")
    
    query = df \
        .writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", CHECKPOINT_LOCATION) \
        .option("path", OUTPUT_PATH_BRONZE) \
        .trigger(processingTime="30 seconds") \
        .option("mergeSchema", "true") \
        .start()
    
    return query

def log_stream_progress(df):
    """Sink for logging stream progress to console"""
    logger.info("📊 Starting console output stream...")
    
    query = df \
        .writeStream \
        .format("console") \
        .option("truncate", "false") \
        .option("numRows", "10") \
        .trigger(processingTime="60 seconds") \
        .start()
    
    return query

# ============================================
# Main Streaming Application
# ============================================
def main():
    """Main application flow"""
    logger.info("="*60)
    logger.info("🚀 FINANCIAL STREAMING APPLICATION STARTED")
    logger.info("="*60)
    
    try:
        # 1. Create Spark session
        spark = create_spark_session()
        
        # 2. Read from Kafka
        kafka_df = read_kafka_stream(spark)
        
        # 3. Parse JSON
        parsed_df = parse_json_payload(kafka_df)
        
        # 4. Add metadata
        enhanced_df = add_processing_metadata(parsed_df)
        
        # 5. Validate data
        validated_df = validate_data(enhanced_df)
        
        # 6. Show sample in console (optional, for monitoring)
        console_query = log_stream_progress(
            validated_df.filter(F.col("is_valid") == True)
        )
        
        # 7. Write to DeltaLake (main sink)
        delta_query = write_to_delta_lake(
            validated_df.filter(F.col("is_valid") == True)
        )
        
        logger.info("\n" + "="*60)
        logger.info("✅ STREAMING PIPELINE INITIALIZED")
        logger.info("="*60)
        logger.info(f"📤 Input Topic: {KAFKA_TOPIC}")
        logger.info(f"💾 Output Path: {OUTPUT_PATH_BRONZE}")
        logger.info(f"🔄 Trigger Interval: 30 seconds")
        logger.info(f"📊 Checkpoint Location: {CHECKPOINT_LOCATION}")
        logger.info("="*60)
        logger.info("\n⏳ Waiting for streaming data...\n")
        
        # Wait for streams to terminate
        spark.streams.awaitAnyTermination()
    
    except KeyboardInterrupt:
        logger.info("\n⏹️ Streaming application stopped by user")
    
    except Exception as e:
        logger.error(f"❌ Fatal error in streaming application: {str(e)}")
        sys.exit(1)
    
    finally:
        logger.info("✅ Shutting down Spark session...")
        spark.stop()
        logger.info("✅ Spark session closed")

# ============================================
# Entry Point
# ============================================
if __name__ == "__main__":
    main()
