import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, sum as _sum, avg, count, row_number, month, year, rank
from pyspark.sql.window import Window

from src.utils.spark_utils import get_spark_session

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
LAKE_DIR = os.path.join(BASE_DIR, "data", "lake")

def build_dim_tables(spark: SparkSession):
    """Builds and writes dimension tables."""
    print("Building Dimension Tables...")
    
    # dim_product
    df_p = spark.read.parquet(os.path.join(LAKE_DIR, "silver", "products"))
    df_p.createOrReplaceTempView("dim_product")
    df_p.write.mode("overwrite").parquet(os.path.join(LAKE_DIR, "gold", "dim_product"))
    
    # dim_store
    df_s = spark.read.parquet(os.path.join(LAKE_DIR, "silver", "stores"))
    df_s.createOrReplaceTempView("dim_store")
    df_s.write.mode("overwrite").parquet(os.path.join(LAKE_DIR, "gold", "dim_store"))

    # dim_date is dynamic based on transactions
    txns = spark.read.parquet(os.path.join(LAKE_DIR, "silver", "transactions"))
    dim_date = txns.select("event_date").distinct() \
        .withColumn("year", year("event_date")) \
        .withColumn("month", month("event_date"))
        
    dim_date.createOrReplaceTempView("dim_date")
    dim_date.write.mode("overwrite").parquet(os.path.join(LAKE_DIR, "gold", "dim_date"))

def build_fact_sales(spark: SparkSession):
    """Builds and writes the central fact table."""
    print("Building fact_sales...")
    df_t = spark.read.parquet(os.path.join(LAKE_DIR, "silver", "transactions"))
    df_p = spark.read.parquet(os.path.join(LAKE_DIR, "gold", "dim_product"))
    
    # Broadcast join small product table
    from pyspark.sql.functions import broadcast
    
    fact_sales = df_t.join(broadcast(df_p), "product_id", "left") \
        .select(
            df_t["transaction_id"],
            df_t["event_date"].alias("date_id"),
            df_t["store_id"],
            df_t["product_id"],
            df_t["quantity"],
            df_t["discount_amount"],
            df_p["cost"],
            df_p["price"]
        ) \
        .withColumn("gross_revenue", col("quantity") * col("price")) \
        .withColumn("net_revenue", col("gross_revenue") - col("discount_amount")) \
        .withColumn("total_cost", col("quantity") * col("cost")) \
        .withColumn("margin", col("net_revenue") - col("total_cost"))
        
    fact_sales.write.mode("overwrite").partitionBy("date_id").parquet(os.path.join(LAKE_DIR, "gold", "fact_sales"))
    fact_sales.createOrReplaceTempView("fact_sales")
    return fact_sales

def build_marts(spark: SparkSession, fact_sales):
    """Computes sophisticated analytical marts using window functions and aggregations."""
    print("Building Marts...")
    
    # 1. mart_daily_store_kpis
    # Rolling 7-day revenue using Window functions
    store_daily = spark.sql("""
        SELECT 
            date_id,
            store_id,
            SUM(net_revenue) as daily_revenue,
            SUM(margin) as daily_margin,
            SUM(quantity) as units_sold,
            AVG(net_revenue) as aov
        FROM fact_sales
        GROUP BY 1, 2
    """)
    
    windowSpec = Window.partitionBy("store_id").orderBy("date_id").rowsBetween(-6, 0)
    store_kpi_mart = store_daily.withColumn("rolling_7d_revenue", _sum("daily_revenue").over(windowSpec))
    store_kpi_mart.write.mode("overwrite").parquet(os.path.join(LAKE_DIR, "gold", "mart_daily_store_kpis"))

    # 2. mart_product_performance (Ranked by Category)
    df_p = spark.read.parquet(os.path.join(LAKE_DIR, "gold", "dim_product"))
    
    prod_perf = fact_sales.join(df_p, "product_id") \
        .groupBy("product_id", "category", "brand") \
        .agg(
            _sum("net_revenue").alias("total_net_revenue"),
            _sum("margin").alias("total_margin"),
            _sum("quantity").alias("total_units_sold")
        ) \
        .withColumn("margin_pct", (col("total_margin") / col("total_net_revenue")) * 100 )

    # Window function: Rank products within their category by net revenue
    cat_window = Window.partitionBy("category").orderBy(col("total_net_revenue").desc())
    prod_perf = prod_perf.withColumn("category_revenue_rank", rank().over(cat_window))
    
    prod_perf.write.mode("overwrite").parquet(os.path.join(LAKE_DIR, "gold", "mart_product_performance"))

def run_gold_modeling():
    spark = get_spark_session("GoldModeling")
    try:
        build_dim_tables(spark)
        fact_sales = build_fact_sales(spark)
        # Explain plan request from requirements
        print("--- Execution Plan for Fact Sales ---")
        fact_sales.explain()
        
        # Cache fact_sales to reuse in mart creation across multiple aggregations
        fact_sales.cache()
        build_marts(spark, fact_sales)
        
    finally:
        spark.stop()

if __name__ == "__main__":
    run_gold_modeling()
