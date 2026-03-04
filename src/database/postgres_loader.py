import os
import pandas as pd
from sqlalchemy import create_engine
from pyspark.sql import SparkSession

from src.utils.spark_utils import get_spark_session

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
LAKE_DIR = os.path.join(BASE_DIR, "data", "lake")

# Database Configuration
POSTGRES_USER = os.getenv("POSTGRES_USER", "retail_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "retail_pass")
POSTGRES_DB = os.getenv("POSTGRES_DB", "retail_db")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")

def get_engine():
    """Returns a SQLAlchemy engine connected to the Postgres database."""
    url = f"postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    return create_engine(url)

def load_table_to_postgres(spark: SparkSession, table_name: str, path: str):
    """
    Reads a Gold layer Parquet table using PySpark, converts to Pandas, and pushes to Postgres.
    (In a fully distributed environment, Spark JDBC writer would be used, but Pandas is simpler for local docker).
    """
    print(f"Loading {table_name} to PostgreSQL...")
    if not os.path.exists(path):
        print(f"Path does not exist: {path}. Skipping.")
        return
        
    df_spark = spark.read.parquet(path)
    
    # Use Arrow-enabled Pandas conversion for speed
    df_pandas = df_spark.toPandas()
    
    engine = get_engine()
    df_pandas.to_sql(table_name, engine, if_exists="replace", index=False)
    print(f"Successfully loaded {len(df_pandas)} rows to {table_name}.")

def run_postgres_loader():
    spark = get_spark_session("PostgresLoader")
    try:
        tables_to_load = {
            "dim_date": os.path.join(LAKE_DIR, "gold", "dim_date"),
            "dim_product": os.path.join(LAKE_DIR, "gold", "dim_product"),
            "dim_store": os.path.join(LAKE_DIR, "gold", "dim_store"),
            "fact_sales": os.path.join(LAKE_DIR, "gold", "fact_sales"),
            "mart_daily_store_kpis": os.path.join(LAKE_DIR, "gold", "mart_daily_store_kpis"),
            "mart_product_performance": os.path.join(LAKE_DIR, "gold", "mart_product_performance")
        }
        
        for table_name, path in tables_to_load.items():
            load_table_to_postgres(spark, table_name, path)
            
    finally:
        spark.stop()

if __name__ == "__main__":
    run_postgres_loader()
