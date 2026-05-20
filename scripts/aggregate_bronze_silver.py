"""
aggregate_bronze_silver.py
Transforms Bronze (raw) layer to Silver (cleaned) layer
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def main():
    # Create Spark session
    spark = SparkSession.builder \
        .appName("BronzeToSilverTransform") \
        .master("spark://spark-master:7077") \
        .config("spark.jars.packages", "io.delta:delta-core_2.12:2.4.0") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("INFO")
    
    try:
        logger.info("="*60)
        logger.info("BRONZE → SILVER TRANSFORMATION STARTED")
        logger.info("="*60)
        
        # Read from Bronze layer
        logger.info("📥 Reading from Bronze layer...")
        bronze_df = spark.read.format("delta") \
            .load("/data/bronze/financial_data") \
            .filter(col("is_valid") == True)
        
        logger.info(f"✅ Loaded {bronze_df.count()} records from Bronze")
        
        # Data cleaning and transformation
        logger.info("🧹 Cleaning data...")
        silver_df = bronze_df \
            .dropDuplicates(["symbol", "timestamp"]) \
            .withColumn("timestamp_clean", to_timestamp(col("timestamp"))) \
            .withColumn("price_rounded", round(col("price"), 2)) \
            .withColumn("volume_k", col("volume") / 1000) \
            .filter(col("price") > 0) \
            .filter(col("volume") > 0)
        
        # Add processing metadata
        logger.info("🔖 Adding metadata...")
        silver_df = silver_df \
            .withColumn("data_quality_score", lit(0.95)) \
            .withColumn("transformation_timestamp", current_timestamp()) \
            .withColumn("layer", lit("silver"))
        
        # Write to Silver layer
        logger.info("💾 Writing to Silver layer...")
        silver_df.write \
            .format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .save("/data/silver/financial_data")
        
        final_count = silver_df.count()
        logger.info(f"✅ Wrote {final_count} clean records to Silver")
        
        logger.info("="*60)
        logger.info("✅ BRONZE → SILVER TRANSFORMATION COMPLETED")
        logger.info("="*60)
        
    except Exception as e:
        logger.error(f"❌ Error during transformation: {str(e)}")
        raise
    
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
