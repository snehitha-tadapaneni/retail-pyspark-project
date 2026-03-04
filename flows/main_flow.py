import logging
from prefect import flow, task

from src.ingestion.extract import ingest_to_bronze
from src.processing.silver_processing import run_silver_processing
from src.processing.gold_modeling import run_gold_modeling
from src.database.postgres_loader import run_postgres_loader

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@task(name="Extract & Download Sources (Bronze)", retries=2, retry_delay_seconds=10)
def ingest_bronze_task():
    logger.info("Starting Bronze Ingestion...")
    ingest_to_bronze()

@task(name="Clean & Transform (Silver)")
def process_silver_task():
    logger.info("Starting Silver Processing...")
    run_silver_processing()

@task(name="Build Marts (Gold)")
def model_gold_task():
    logger.info("Starting Gold Modeling...")
    run_gold_modeling()

@task(name="Load Gold to Postgres")
def load_postgres_task():
    logger.info("Loading Gold tables to PostgreSQL...")
    run_postgres_loader()

@flow(name="PySpark Retail Analytics Pipeline")
def retail_pipeline_flow():
    """
    End-to-End PySpark Lakehouse Pipeline.
    1. Extracts/generates realistic retail data (Bronze)
    2. Cleans records, drops nulls, enforces schema (Silver)
    3. Models into Star Schema and aggregate Marts (Gold)
    4. Pushes Gold tables to Postgres for Dashboard serving
    """
    # Define the DAG manually or sequentially
    b_state = ingest_bronze_task()
    s_state = process_silver_task(wait_for=[b_state])
    g_state = model_gold_task(wait_for=[s_state])
    load_postgres_task(wait_for=[g_state])

if __name__ == "__main__":
    retail_pipeline_flow()
