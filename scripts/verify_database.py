import os
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# Load database credentials
load_dotenv()

# Create PostgreSQL connection
connection_url = URL.create(
    drivername="postgresql+psycopg",
    username=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    host=os.getenv("DB_HOST"),
    port=int(os.getenv("DB_PORT")),
    database=os.getenv("DB_NAME")
)

engine = create_engine(connection_url)

# -----------------------------------------
# 1. Verify raw table row counts
# -----------------------------------------

count_query = text("""
SELECT 'customers' AS table_name, COUNT(*) AS total_rows FROM raw.customers
UNION ALL
SELECT 'geolocation', COUNT(*) FROM raw.geolocation
UNION ALL
SELECT 'orders', COUNT(*) FROM raw.orders
UNION ALL
SELECT 'order_items', COUNT(*) FROM raw.order_items
UNION ALL
SELECT 'order_payments', COUNT(*) FROM raw.order_payments
UNION ALL
SELECT 'order_reviews', COUNT(*) FROM raw.order_reviews
UNION ALL
SELECT 'products', COUNT(*) FROM raw.products
UNION ALL
SELECT 'sellers', COUNT(*) FROM raw.sellers
UNION ALL
SELECT 'product_category_translation', COUNT(*) FROM raw.product_category_translation
ORDER BY table_name;
""")

# -----------------------------------------
# 2. Inspect audit table structures
# -----------------------------------------

audit_query = text("""
SELECT
    table_schema,
    table_name,
    column_name,
    data_type
FROM information_schema.columns
WHERE table_name IN ('pipeline_runs', 'file_ingestion_log')
ORDER BY table_schema, table_name, ordinal_position;
""")
review_query = text("""
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT review_id) AS unique_review_ids
FROM raw.order_reviews;
""")

duplicate_query = text("""
SELECT
    review_id,
    COUNT(*) AS occurrences
FROM raw.order_reviews
GROUP BY review_id
HAVING COUNT(*) > 1
ORDER BY occurrences DESC
LIMIT 20;
""")

with engine.connect() as connection:

    print("\n========== RAW TABLE ROW COUNTS ==========\n")

    results = connection.execute(count_query)

    for row in results:
        print(f"{row.table_name:<30} {row.total_rows:>12,}")

    print("\n========== AUDIT TABLE STRUCTURES ==========\n")

    results = connection.execute(audit_query)

    for row in results:
        print(
            f"{row.table_schema}.{row.table_name} | "
            f"{row.column_name} | {row.data_type}"
        )

    print("\n========== REVIEW TABLE VALIDATION ==========\n")

    review_result = connection.execute(review_query).one()

    print(f"Total review rows: {review_result.total_rows:,}")
    print(f"Unique review IDs: {review_result.unique_review_ids:,}")

    print("\n========== DUPLICATE REVIEW IDs ==========\n")

    for row in connection.execute(duplicate_query):
        print(row)

engine.dispose()

print("\nDatabase verification completed!")