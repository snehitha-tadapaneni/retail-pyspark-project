import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
import pandas as pd

from src.utils.spark_utils import get_spark_session

@pytest.fixture(scope="session")
def spark():
    """Create a single local Spark session for all tests."""
    spark = get_spark_session("PyTest_Retail")
    yield spark
    spark.stop()

def test_spark_session_creation(spark):
    assert spark is not None
    assert type(spark) == SparkSession

def test_silver_data_quality_logic(spark):
    """Test the logic that filters bad records from good records."""
    schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("store_id", StringType(), True),
        StructField("quantity", IntegerType(), True),
        # Using a valid date string to bypass INVALID_DATE check
        StructField("timestamp_str", StringType(), True) 
    ])
    
    data = [
        ("T1", "P1", "S1", 5, "2024-01-01"),  # Good
        ("T2", None, "S2", 2, "2024-01-01"),  # Bad (Null product)
        ("T3", "P2", "S3", -1, "2024-01-01"), # Bad (Negative quantity)
        ("T4", "P3", "S1", 10, "INVALID_DATE") # Bad (Invalid date string)
    ]
    
    df = spark.createDataFrame(data, schema)
    
    bad_record_cond = (
        (df["product_id"].isNull()) | 
        (df["store_id"].isNull()) | 
        (df["quantity"] < 0) |
        (df["timestamp_str"] == "INVALID_DATE")
    )
    
    df_good = df.filter(~bad_record_cond)
    df_bad = df.filter(bad_record_cond)
    
    assert df_good.count() == 1
    assert df_bad.count() == 3
    
    # Check that T1 is the only good record
    assert df_good.collect()[0]["transaction_id"] == "T1"

def test_gold_revenue_calculation(spark):
    """Test the fact table calculation logic for revenue and margin."""
    
    txns_data = [("T1", "P1", 2, 0.0), ("T2", "P2", 1, 5.0)]
    txns_schema = ["transaction_id", "product_id", "quantity", "discount_amount"]
    df_t = spark.createDataFrame(txns_data, txns_schema)
    
    prod_data = [("P1", 10.0, 20.0), ("P2", 50.0, 100.0)]
    prod_schema = ["product_id", "cost", "price"]
    df_p = spark.createDataFrame(prod_data, prod_schema)
    
    # Join and calculate
    fact = df_t.join(df_p, "product_id") \
        .withColumn("gross_revenue", df_t["quantity"] * df_p["price"]) \
        .withColumn("net_revenue", (df_t["quantity"] * df_p["price"]) - df_t["discount_amount"]) \
        .withColumn("total_cost", df_t["quantity"] * df_p["cost"]) \
        .withColumn("margin", ((df_t["quantity"] * df_p["price"]) - df_t["discount_amount"]) - (df_t["quantity"] * df_p["cost"]))
        
    results = fact.collect()
    
    # T1: Qty 2, Price 20 (Gross=40), Cost 10 (Total Cost=20), Discount 0 (Net=40), Margin (40-20)=20
    t1 = [r for r in results if r["transaction_id"] == "T1"][0]
    assert t1["gross_revenue"] == 40.0
    assert t1["net_revenue"] == 40.0
    assert t1["margin"] == 20.0
    
    # T2: Qty 1, Price 100 (Gross=100), Cost 50 (Total Cost=50), Discount 5 (Net=95), Margin (95-50)=45
    t2 = [r for r in results if r["transaction_id"] == "T2"][0]
    assert t2["gross_revenue"] == 100.0
    assert t2["net_revenue"] == 95.0
    assert t2["margin"] == 45.0
