import os
from pyspark.sql import SparkSession

def get_spark_session(app_name: str = "RetailAnalytics") -> SparkSession:
    """
    Initializes and returns a PySpark session configured for local execution.
    """
    # Create absolute paths for the warehouse directory
    warehouse_dir = os.path.abspath("spark-warehouse")
    
    # Optimize local spark configuration
    spark = SparkSession.builder \
        .appName(app_name) \
        .master("local[*]") \
        .config("spark.sql.warehouse.dir", warehouse_dir) \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.default.parallelism", "8") \
        .config("spark.driver.memory", "2g") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
        
    return spark
