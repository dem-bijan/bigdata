"""
validate.py
Data quality validation checks
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import logging
import sys

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def main():
    spark = SparkSession.builder \
        .appName("DataQualityValidation") \
        .master("spark://spark-master:7077") \
        .config("spark.jars.packages", "io.delta:delta-core_2.12:2.4.0") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARNING")
    
    try:
        logger.info("="*60)
        logger.info("DATA QUALITY VALIDATION STARTED")
        logger.info("="*60)
        
        # Read Gold layer data
        logger.info("📥 Reading Gold layer data...")
        gold_df = spark.read.format("delta") \
            .load("/data/gold/financial_data")
        
        total_records = gold_df.count()
        logger.info(f"✅ Loaded {total_records} records")
        
        # Perform validations
        validations = {}
        
        # 1. Check for nulls
        logger.info("\n1️⃣ Checking for null values...")
        null_records = gold_df \
            .where(col("symbol").isNull() | 
                   col("avg_price").isNull() |
                   col("transaction_count").isNull()) \
            .count()
        validations['null_check'] = (null_records == 0, f"Null records: {null_records}")
        logger.info(f"   Result: {null_records} records with nulls")
        
        # 2. Check price ranges
        logger.info("\n2️⃣ Checking price value ranges...")
        invalid_prices = gold_df \
            .where((col("avg_price") <= 0) | (col("avg_price") > 1000000)) \
            .count()
        validations['price_range'] = (invalid_prices == 0, f"Invalid prices: {invalid_prices}")
        logger.info(f"   Result: {invalid_prices} records with invalid prices")
        
        # 3. Check volume values
        logger.info("\n3️⃣ Checking volume values...")
        invalid_volumes = gold_df \
            .where((col("total_volume_k") < 0) | (col("total_volume_k").isNull())) \
            .count()
        validations['volume_check'] = (invalid_volumes == 0, f"Invalid volumes: {invalid_volumes}")
        logger.info(f"   Result: {invalid_volumes} records with invalid volumes")
        
        # 4. Check symbol values
        logger.info("\n4️⃣ Checking symbol values...")
        valid_symbols = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA']
        invalid_symbols = gold_df \
            .where(~col("symbol").isin(valid_symbols)) \
            .count()
        validations['symbol_check'] = (invalid_symbols == 0, f"Invalid symbols: {invalid_symbols}")
        logger.info(f"   Result: {invalid_symbols} records with invalid symbols")
        
        # 5. Check transaction counts
        logger.info("\n5️⃣ Checking transaction counts...")
        invalid_counts = gold_df \
            .where(col("transaction_count") <= 0) \
            .count()
        validations['count_check'] = (invalid_counts == 0, f"Invalid counts: {invalid_counts}")
        logger.info(f"   Result: {invalid_counts} records with invalid counts")
        
        # 6. Check data freshness (optional)
        logger.info("\n6️⃣ Checking data freshness...")
        old_records = gold_df \
            .where(datediff(current_timestamp(), col("transformation_timestamp")) > 24) \
            .count()
        validations['freshness_check'] = (old_records == 0, f"Stale records: {old_records}")
        logger.info(f"   Result: {old_records} records older than 24 hours")
        
        # 7. Check for duplicates
        logger.info("\n7️⃣ Checking for duplicates...")
        total = gold_df.count()
        distinct = gold_df.select("symbol", "hour").distinct().count()
        has_duplicates = total > distinct
        validations['duplicate_check'] = (not has_duplicates, f"Duplicates: {total - distinct}")
        logger.info(f"   Result: {total - distinct} potential duplicate records")
        
        # 8. Check schema
        logger.info("\n8️⃣ Checking schema...")
        expected_columns = ['symbol', 'avg_price', 'transaction_count', 'layer']
        actual_columns = gold_df.columns
        missing_columns = [c for c in expected_columns if c not in actual_columns]
        validations['schema_check'] = (len(missing_columns) == 0, f"Missing: {missing_columns}")
        logger.info(f"   Result: {len(missing_columns)} missing columns")
        
        # Generate report
        logger.info("\n" + "="*60)
        logger.info("VALIDATION REPORT")
        logger.info("="*60)
        
        passed = 0
        failed = 0
        
        for check_name, (passed_bool, message) in validations.items():
            status = "✅ PASS" if passed_bool else "❌ FAIL"
            logger.info(f"{status} | {check_name}: {message}")
            if passed_bool:
                passed += 1
            else:
                failed += 1
        
        logger.info("="*60)
        logger.info(f"SUMMARY: {passed} passed, {failed} failed")
        logger.info("="*60)
        
        # Show sample data
        logger.info("\nSAMPLE DATA:")
        gold_df.limit(5).show(truncate=False)
        
        # Fail if any validation failed
        if failed > 0:
            logger.error(f"❌ Data quality validation FAILED ({failed} checks)")
            sys.exit(1)
        else:
            logger.info("✅ All data quality checks PASSED!")
            sys.exit(0)
        
    except Exception as e:
        logger.error(f"❌ Validation error: {str(e)}")
        sys.exit(1)
    
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
