
import os
import subprocess
from pathlib import Path

import pendulum
import psycopg

from airflow import DAG
from airflow.operators.python import PythonOperator


BASE_DIR = Path("/opt/airflow")
SCRIPTS_DIR = BASE_DIR / "scripts"
SQL_DIR = BASE_DIR / "sql"


def get_db_connection():
    return psycopg.connect(
        host=os.environ["DB_HOST"],
        port=os.environ["DB_PORT"],
        dbname=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
    )


def ingest_bronze():
    """Load source CSV files into the Bronze layer."""
    subprocess.run(
        ["python", str(SCRIPTS_DIR / "ingest_raw.py")],
        cwd=str(BASE_DIR),
        check=True,
    )


def execute_sql_file(filename):
    """Execute a SQL transformation script."""
    sql_path = SQL_DIR / filename
    sql_text = sql_path.read_text(encoding="utf-8")

    with get_db_connection() as conn:
        conn.execute(sql_text, prepare=False)

    print(f"Successfully executed: {filename}")


def build_silver():
    execute_sql_file("04_create_silver.sql")


def build_gold():
    execute_sql_file("05_create_gold.sql")


def run_analysis():
    execute_sql_file("06_analysis_queries.sql")


def validate_pipeline():
    """Run basic quality checks and log layer row counts."""

    checks = {
        "orders_missing_purchase_date": """
            SELECT COUNT(*) FROM silver.orders
            WHERE order_purchase_timestamp IS NULL
        """,
        "order_items_missing_price": """
            SELECT COUNT(*) FROM silver.order_items
            WHERE price IS NULL
        """,
        "order_items_missing_product": """
            SELECT COUNT(*) FROM silver.order_items
            WHERE product_id IS NULL
        """,
        "order_items_missing_seller": """
            SELECT COUNT(*) FROM silver.order_items
            WHERE seller_id IS NULL
        """,
        "orders_missing_customer": """
            SELECT COUNT(*) FROM silver.orders
            WHERE customer_id IS NULL
        """,
        "invalid_review_scores": """
            SELECT COUNT(*) FROM silver.order_reviews
            WHERE review_score IS NULL
               OR review_score NOT BETWEEN 1 AND 5
        """,
    }

    with get_db_connection() as conn:
        for check_name, query in checks.items():
            result = conn.execute(query).fetchone()[0]
            print(f"{check_name}: {result}")

            if result > 0:
                raise ValueError(
                    f"Data quality check failed: {check_name} ({result} records)"
                )

        tables = [
            "raw.orders",
            "silver.orders",
            "gold.fact_order_items",
            "gold.dim_customers",
            "gold.dim_products",
            "gold.dim_sellers",
        ]

        for table in tables:
            count = conn.execute(
                f"SELECT COUNT(*) FROM {table}"
            ).fetchone()[0]
            print(f"{table}: {count} rows")


with DAG(
    dag_id="olist_end_to_end_pipeline",
    description="Olist data pipeline: Bronze to Silver to Gold",
    start_date=pendulum.datetime(2026, 12, 16, tz="Asia/Kolkata"),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data_engineering",
        "retries": 2,
    },
    tags=["olist", "data-engineering", "medallion"],
) as dag:

    bronze_task = PythonOperator(
        task_id="ingest_bronze",
        python_callable=ingest_bronze,
    )

    silver_task = PythonOperator(
        task_id="build_silver",
        python_callable=build_silver,
    )

    gold_task = PythonOperator(
        task_id="build_gold",
        python_callable=build_gold,
    )

    quality_task = PythonOperator(
        task_id="validate_pipeline",
        python_callable=validate_pipeline,
    )

    analysis_task = PythonOperator(
        task_id="run_analytical_queries",
        python_callable=run_analysis,
    )

    bronze_task >> silver_task >> gold_task >> quality_task >> analysis_task
