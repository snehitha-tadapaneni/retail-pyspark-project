import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, when, to_date

from src.utils.spark_utils import get_spark_session

# Base Paths
BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
LAKE_DIR = os.path.join(BASE_DIR, "data", "lake")

def process_dimensions(spark: SparkSession):
    """Processes static dimension data from Bronze to Silver."""
    print("Processing Products (Bronze -> Silver)...")
    products_bronze = os.path.join(LAKE_DIR, "bronze", "products", "products.parquet")
    products_silver = os.path.join(LAKE_DIR, "silver", "products")
    
    if os.path.exists(products_bronze):
        df_p = spark.read.parquet(products_bronze)
        df_p = df_p.dropDuplicates(["product_id"]).na.drop(subset=["product_id"])
        df_p.write.mode("overwrite").parquet(products_silver)
        
    print("Processing Stores (Bronze -> Silver)...")
    stores_bronze = os.path.join(LAKE_DIR, "bronze", "stores", "stores.parquet")
    stores_silver = os.path.join(LAKE_DIR, "silver", "stores")
    
    if os.path.exists(stores_bronze):
        df_s = spark.read.parquet(stores_bronze)
        df_s = df_s.dropDuplicates(["store_id"]).na.drop(subset=["store_id"])
        df_s.write.mode("overwrite").parquet(stores_silver)

def process_transactions(spark: SparkSession):
    """Processes transaction data with quality checks, quarantine for bad records, and incremental logic."""
    print("Processing Transactions (Bronze -> Silver)...")
    txns_bronze = os.path.join(LAKE_DIR, "bronze", "transactions")
    txns_silver = os.path.join(LAKE_DIR, "silver", "transactions")
    txns_quarantine = os.path.join(LAKE_DIR, "quarantine", "transactions")
    
    if not os.path.exists(txns_bronze):
        print("No transactions found in bronze.")
        return
        
    # Read Bronze data
    df = spark.read.parquet(txns_bronze)
    
    # 1. Deduplication
    df = df.dropDuplicates(["transaction_id", "product_id"])
    
    # 2. Data Quality Checks (Nulls, negative quantities, malformed dates)
    # Define condition for a 'bad' record
    bad_record_cond = (
        col("product_id").isNull() | 
        col("store_id").isNull() | 
        (col("quantity") < 0) |
        (col("timestamp_str") == "INVALID_DATE")
    )
    
    # Split into good and bad records
    df_bad = df.filter(bad_record_cond).withColumn("quarantine_reason", lit("Failed Data Quality Check"))
    df_good = df.filter(~bad_record_cond)
    
    # 3. Write Quarantine records
    if df_bad.count() > 0:
        print(f"Quarantining {df_bad.count()} malformed records...")
        df_bad.write.mode("append").parquet(txns_quarantine)
        
    # 4. Write Good records to Silver (Partitioned by event_date natively supported by Spark)
    # We use partitionOverwriteMode=dynamic to safely overwrite only the dates we've re-processed 
    # instead of the entire table, simulating incremental processing
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    
    print(f"Writing {df_good.count()} clean records to Silver...")
    df_good.write \
        .mode("overwrite") \
        .partitionBy("event_date") \
        .parquet(txns_silver)

def run_silver_processing():
    spark = get_spark_session("SilverProcessing")
    try:
        process_dimensions(spark)
        process_transactions(spark)
    finally:
        spark.stop()

if __name__ == "__main__":
    run_silver_processing()
