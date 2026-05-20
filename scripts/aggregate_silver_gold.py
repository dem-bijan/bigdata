"""
aggregate_silver_gold.py
Transforms Silver (cleaned) layer to Gold (aggregated) layer
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def main():
    # Create Spark session
    spark = SparkSession.builder \
        .appName("SilverToGoldTransform") \
        .master("spark://spark-master:7077") \
        .config("spark.jars.packages", "io.delta:delta-core_2.12:2.4.0") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("INFO")
    
    try:
        logger.info("="*60)
        logger.info("SILVER → GOLD TRANSFORMATION STARTED")
        logger.info("="*60)
        
        # Read from Silver layer
        logger.info("📥 Reading from Silver layer...")
        silver_df = spark.read.format("delta") \
            .load("/data/silver/financial_data")
        
        logger.info(f"✅ Loaded {silver_df.count()} records from Silver")
        
        # Create hourly aggregations
        logger.info("📊 Creating hourly aggregations...")
        hourly_agg = silver_df \
            .withColumn("hour", date_trunc('hour', col("timestamp_clean"))) \
            .groupBy("hour", "symbol") \
            .agg(
                count("*").alias("transaction_count"),
                avg("price").alias("avg_price"),
                max("price").alias("max_price"),
                min("price").alias("min_price"),
                sum("volume_k").alias("total_volume_k"),
                stddev("price").alias("price_stddev"),
                max("bid_ask_spread").alias("max_spread")
            ) \
            .withColumn("layer", lit("gold")) \
            .withColumn("aggregation_type", lit("hourly"))
        
        # Create daily aggregations
        logger.info("📅 Creating daily aggregations...")
        daily_agg = silver_df \
            .withColumn("day", date_trunc('day', col("timestamp_clean"))) \
            .groupBy("day", "symbol") \
            .agg(
                count("*").alias("transaction_count"),
                avg("price").alias("avg_price"),
                max("price").alias("max_price"),
                min("price").alias("min_price"),
                sum("volume_k").alias("total_volume_k"),
                first("open").alias("open_price"),
                last("price").alias("close_price")
            ) \
            .withColumn("layer", lit("gold")) \
            .withColumn("aggregation_type", lit("daily"))
        
        # Create symbol-level summary
        logger.info("🎯 Creating symbol summary...")
        symbol_summary = silver_df \
            .groupBy("symbol") \
            .agg(
                count("*").alias("total_transactions"),
                avg("price").alias("avg_price"),
                max("price").alias("52w_high"),
                min("price").alias("52w_low"),
                sum("volume_k").alias("total_volume_k"),
                avg("volume").alias("avg_volume"),
                max("bid_ask_spread").alias("max_spread")
            ) \
            .withColumn("measurement_timestamp", current_timestamp()) \
            .withColumn("layer", lit("gold")) \
            .withColumn("aggregation_type", lit("summary"))
        
        # Union all aggregations
        logger.info("🔗 Combining all aggregations...")
        gold_df = hourly_agg.union(daily_agg.withColumn("hour", col("day"))) \
            .union(symbol_summary.withColumn("hour", current_timestamp()))
        
        # Add metadata
        gold_df = gold_df \
            .withColumn("transformation_timestamp", current_timestamp()) \
            .withColumn("data_quality_score", lit(0.98))
        
        # Write to Gold layer
        logger.info("💾 Writing to Gold layer...")
        gold_df.write \
            .format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .save("/data/gold/financial_data")
        
        final_count = gold_df.count()
        logger.info(f"✅ Wrote {final_count} aggregated records to Gold")
        
        # Print sample statistics
        logger.info("\n📊 SAMPLE GOLD LAYER DATA:")
        gold_df.limit(10).show(truncate=False)
        
        logger.info("="*60)
        logger.info("✅ SILVER → GOLD TRANSFORMATION COMPLETED")
        logger.info("="*60)
        
    except Exception as e:
        logger.error(f"❌ Error during transformation: {str(e)}")
        raise
    
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
