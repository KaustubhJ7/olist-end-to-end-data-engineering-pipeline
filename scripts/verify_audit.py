
import os
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

load_dotenv()

connection_url = URL.create(
    drivername="postgresql+psycopg",
    username=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    host=os.getenv("DB_HOST"),
    port=int(os.getenv("DB_PORT")),
    database=os.getenv("DB_NAME")
)

engine = create_engine(connection_url)

runs_query = text("""
SELECT
    run_id,
    pipeline_name,
    start_time,
    end_time,
    status,
    error_message
FROM audit.pipeline_runs
ORDER BY run_id DESC
LIMIT 10;
""")

ingestion_query = text("""
SELECT
    run_id,
    source_file,
    source_rows,
    inserted_rows,
    updated_rows,
    rejected_rows,
    ingestion_status,
    ingestion_time
FROM audit.file_ingestion_log
ORDER BY ingestion_id DESC;
""")

with engine.connect() as connection:

    print("\n========== PIPELINE RUN HISTORY ==========\n")

    for row in connection.execute(runs_query):
        print(row)

    print("\n========== FILE INGESTION HISTORY ==========\n")

    for row in connection.execute(ingestion_query):
        print(row)

engine.dispose()

print("\nAudit verification completed!")
