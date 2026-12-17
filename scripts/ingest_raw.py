
from pathlib import Path
import os
import hashlib
import time

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from sqlalchemy import MetaData, Table, func, or_, literal_column
from sqlalchemy.dialects.postgresql import insert as pg_insert


# -----------------------------------------------------
# 1. Project configuration
# -----------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent.parent
RAW_DIR = BASE_DIR / "data" / "raw"

CHUNK_SIZE = 50_000
PIPELINE_NAME = "olist_raw_ingestion"

load_dotenv(BASE_DIR / ".env")


# -----------------------------------------------------
# 2. PostgreSQL connection
# -----------------------------------------------------

connection_url = URL.create(
    drivername="postgresql+psycopg2",
    username=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    host=os.getenv("DB_HOST"),
    port=int(os.getenv("DB_PORT")),
    database=os.getenv("DB_NAME"),
)

engine = create_engine(connection_url)


# -----------------------------------------------------
# 3. Source file configuration
# -----------------------------------------------------

SOURCE_FILES = {
    "olist_customers_dataset.csv": "customers",
    "olist_geolocation_dataset.csv": "geolocation",
    "olist_orders_dataset.csv": "orders",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
    "product_category_name_translation.csv": "product_category_translation",
}

# -----------------------------------------------------
# 4. Create a pipeline run
# -----------------------------------------------------

def start_pipeline_run():
    query = text("""
        INSERT INTO audit.pipeline_runs (pipeline_name, status)
        VALUES (:pipeline_name, 'RUNNING')
        RETURNING run_id;
    """)

    with engine.begin() as connection:
        run_id = connection.execute(
            query,
            {"pipeline_name": PIPELINE_NAME}
        ).scalar_one()

    print(f"Pipeline started. Run ID: {run_id}")
    return run_id

# -----------------------------------------------------
# 5. Log individual file ingestion
# -----------------------------------------------------

def log_file_ingestion(
    run_id,
    source_file,
    source_rows,
    inserted_rows,
    updated_rows=0,
    rejected_rows=0,
    file_checksum=None,
    status="SUCCESS"
):
    query = text("""
        INSERT INTO audit.file_ingestion_log (
            run_id,
            source_file,
            source_rows,
            inserted_rows,
            updated_rows,
            rejected_rows,
            file_checksum,
            ingestion_status
        )
        VALUES (
            :run_id,
            :source_file,
            :source_rows,
            :inserted_rows,
            :updated_rows,
            :rejected_rows,
            :file_checksum,
            :status
        );
    """)

    with engine.begin() as connection:
        connection.execute(query, {
            "run_id": run_id,
            "source_file": source_file,
            "source_rows": source_rows,
            "inserted_rows": inserted_rows,
            "updated_rows": updated_rows,
            "rejected_rows": rejected_rows,
            "file_checksum": file_checksum,
            "status": status
        })

# -----------------------------------------------------
# 6. Generate file checksum
# -----------------------------------------------------

def calculate_file_checksum(file_path):
    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()

# -----------------------------------------------------
# 7. Primary keys for incremental ingestion
# -----------------------------------------------------

PRIMARY_KEYS = {
    "customers": ["customer_id"],
    "geolocation": ["source_row_hash"],
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["review_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "product_category_translation": ["product_category_name"],
}

# -----------------------------------------------------
# 8. Prepare each CSV chunk
# -----------------------------------------------------

def prepare_chunk(chunk, table_name, run_id, source_file):

    # Generate a unique hash for each geolocation row
    if table_name == "geolocation":
        row_values = (
            chunk.fillna("")
                 .astype(str)
                 .agg("\x1f".join, axis=1)
        )

        chunk["source_row_hash"] = row_values.map(
            lambda value: hashlib.sha256(
                value.encode("utf-8")
            ).hexdigest()
        )

    # Replace pandas missing values with Python None
    chunk = chunk.astype("string").astype(object).where(
        pd.notna(chunk), None
    )

    # Add ingestion metadata
    chunk["run_id"] = run_id
    chunk["source_file"] = source_file

    return chunk


# -----------------------------------------------------
# 9. Load records into PostgreSQL using UPSERT
# -----------------------------------------------------

def upsert_chunk(chunk, table_name):

    metadata = MetaData()

    table = Table(
        table_name,
        metadata,
        schema="raw",
        autoload_with=engine
    )

    primary_keys = PRIMARY_KEYS[table_name]

    # Remove duplicate primary keys within this chunk
    original_rows = len(chunk)

    chunk = chunk.drop_duplicates(
        subset=primary_keys,
        keep="last"
    )

    duplicate_rows = original_rows - len(chunk)

    if duplicate_rows > 0:
        print(f"Duplicate rows removed: {duplicate_rows:,}")

    update_columns = {
        column.name: getattr(
            pg_insert(table).excluded,
            column.name
        )
        for column in table.columns
        if column.name not in primary_keys
        and column.name != "ingested_at"
    }

    update_columns["ingested_at"] = func.now()

    inserted_rows = 0
    updated_rows = 0

    records = chunk.to_dict(orient="records")

    with engine.begin() as connection:

        for start in range(0, len(records), 1000):

            batch = records[start:start + 1000]

            insert_statement = pg_insert(table).values(batch)

            excluded = insert_statement.excluded

            source_columns = [
                column.name
                for column in table.columns
                if column.name not in primary_keys
                and column.name not in (
                    "run_id",
                    "source_file",
                    "ingested_at"
                )
            ]

            change_condition = or_(
                *[
                    table.c[column].is_distinct_from(
                        excluded[column]
                    )
                    for column in source_columns
                ]
            )

            statement = insert_statement.on_conflict_do_update(
                index_elements=primary_keys,
                set_=update_columns,
                where=change_condition
            ).returning(
                literal_column("(xmax = 0)").label("was_inserted")
            )

            result = connection.execute(statement)

            for row in result.fetchall():

                if row.was_inserted:
                    inserted_rows += 1
                else:
                    updated_rows += 1

    return {
        "inserted_rows": inserted_rows,
        "updated_rows": updated_rows,
        "rejected_rows": duplicate_rows
    }


# -----------------------------------------------------
# 10. Process an individual CSV file
# -----------------------------------------------------

def process_csv_file(run_id, source_file, table_name):

    file_path = RAW_DIR / source_file

    if not file_path.exists():
        raise FileNotFoundError(
            f"Source file not found: {file_path}"
        )

    print(f"\nProcessing: {source_file}")

    file_checksum = calculate_file_checksum(file_path)

    source_rows = 0
    total_inserted = 0
    total_updated = 0
    total_rejected = 0

    start_time = time.time()

    for chunk in pd.read_csv(
        file_path,
        chunksize=CHUNK_SIZE,
        dtype=str,
        keep_default_na=False
    ):

        source_rows += len(chunk)

        chunk = prepare_chunk(
            chunk,
            table_name,
            run_id,
            source_file
        )

        result = upsert_chunk(
            chunk,
            table_name
        )

        total_inserted += result["inserted_rows"]
        total_updated += result["updated_rows"]
        total_rejected += result["rejected_rows"]

    elapsed_time = round(time.time() - start_time, 2)

    # Record accurate ingestion metrics
    log_file_ingestion(
        run_id=run_id,
        source_file=source_file,
        source_rows=source_rows,
        inserted_rows=total_inserted,
        updated_rows=total_updated,
        rejected_rows=total_rejected,
        file_checksum=file_checksum,
        status="SUCCESS"
    )

    print(f"Source rows: {source_rows:,}")
    print(f"Inserted rows: {total_inserted:,}")
    print(f"Updated rows: {total_updated:,}")
    print(f"Rejected duplicate rows: {total_rejected:,}")
    print(f"Processing time: {elapsed_time} seconds")

    return {
        "source_rows": source_rows,
        "inserted_rows": total_inserted,
        "updated_rows": total_updated,
        "rejected_rows": total_rejected,
        "checksum": file_checksum,
        "elapsed_time": elapsed_time
    }

# -----------------------------------------------------
# 11. Main pipeline execution
# -----------------------------------------------------

def run_pipeline():

    run_id = start_pipeline_run()

    try:
        for source_file, table_name in SOURCE_FILES.items():

            process_csv_file(
                run_id,
                source_file,
                table_name
            )

        with engine.begin() as connection:
            connection.execute(
                text("""
                    UPDATE audit.pipeline_runs
                    SET status = 'SUCCESS',
                        end_time = CURRENT_TIMESTAMP
                    WHERE run_id = :run_id;
                """),
                {"run_id": run_id}
            )

        print("\nPipeline completed successfully!")

    except Exception as error:

        with engine.begin() as connection:
            connection.execute(
                text("""
                    UPDATE audit.pipeline_runs
                    SET status = 'FAILED',
                        end_time = CURRENT_TIMESTAMP,
                        error_message = :error_message
                    WHERE run_id = :run_id;
                """),
                {
                    "run_id": run_id,
                    "error_message": str(error)
                }
            )

        print(f"\nPipeline failed: {error}")
        raise
# -----------------------------------------------------
# 12. Execute pipeline
# -----------------------------------------------------

if __name__ == "__main__":
    try:
        run_pipeline()
    finally:
        engine.dispose()