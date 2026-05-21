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
        
        # Write each aggregation separately (avoid UNION schema mismatch)
        logger.info("💾 Writing hourly aggregation to Gold (Delta)...")
        hourly_agg.write.format("delta").mode("append") \
            .option("mergeSchema", "true").save("/data/gold/hourly")

        logger.info("💾 Writing daily aggregation to Gold (Delta)...")
        daily_agg.write.format("delta").mode("append") \
            .option("mergeSchema", "true").save("/data/gold/daily")

        logger.info("💾 Writing symbol summary to Gold (Delta)...")
        symbol_summary.write.format("delta").mode("overwrite") \
            .option("mergeSchema", "true").save("/data/gold/symbol_summary")

        # Use symbol_summary as gold_df for Postgres export
        gold_df = symbol_summary
        
        final_count = gold_df.count()
        logger.info(f"✅ Wrote {final_count} symbol aggregations to Gold (Delta)")
        
        # Export to PostgreSQL for Superset visualisation
        logger.info("💾 Exporting Gold layer to PostgreSQL for Superset...")
        pg_url = "jdbc:postgresql://postgres_airflow:5432/airflow"
        pg_props = {
            "user": "airflow",
            "password": "airflow",
            "driver": "org.postgresql.Driver"
        }
        gold_df.write.jdbc(url=pg_url, table="gold_financial_data", mode="overwrite", properties=pg_props)
        logger.info("✅ Gold data exported to PostgreSQL table 'gold_financial_data'")

        # Print sample statistics
        logger.info("\n📊 SAMPLE GOLD LAYER DATA:")
        gold_df.show(truncate=False)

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
