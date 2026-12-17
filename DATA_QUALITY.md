# Data Quality Documentation

## 1. Overview

Data quality is addressed across the Bronze, Silver and Gold layers of the Olist data pipeline.

The objective is to preserve source data, standardize values, handle duplicates and invalid records, and validate the datasets before analytical use.

## 2. Bronze Layer

The Bronze layer stores ingested source data in PostgreSQL.

### Ingestion controls

- CSV files are processed in chunks.
- PostgreSQL UPSERT logic handles existing records.
- Primary-key conflicts are handled during ingestion.
- Unchanged records are checked using `IS DISTINCT FROM`.
- SHA256 row hashes are used for geolocation records, which do not have a natural unique key.
- Duplicate records within incoming chunks are handled.
- Source file checksums and row statistics are recorded.

### Audit tables

| Table | Purpose |
|---|---|
| `audit.pipeline_runs` | Tracks pipeline execution status, start and end times, and errors |
| `audit.file_ingestion_log` | Tracks source rows, inserted rows, updated rows, rejected rows and file checksums |
| `audit.data_quality_log` | Provides a table structure for recording data quality results |

## 3. Silver Layer

The Silver layer standardizes source data and converts raw text values into appropriate data types.

### Implemented transformations

- Safe numeric, integer, timestamp and double conversions.
- Handling of missing identifiers and selected invalid values.
- Deduplication using source keys.
- Rejected-record storage in `silver.rejected_records`.
- Standardization of the source tables into typed Silver tables.

### Silver tables

- `silver.customers`
- `silver.geolocation`
- `silver.orders`
- `silver.order_items`
- `silver.order_payments`
- `silver.order_reviews`
- `silver.products`
- `silver.sellers`
- `silver.product_category_translation`

## 4. Data Quality Validation Checks

The Airflow task `validate_pipeline` executes the following checks.

| Check | Validation rule |
|---|---|
| Missing purchase date | Orders must have a purchase timestamp |
| Missing item price | Order items must have a valid price |
| Missing product | Order items must have a product ID |
| Missing seller | Order items must have a seller ID |
| Missing customer | Orders must have a customer ID |
| Invalid review score | Review scores must be between 1 and 5 and not NULL |

The task fails if any of these checks return a non-zero count.

## 5. Gold Layer

The Gold layer contains a dimensional model for analytical queries.

### Dimensions

- `gold.dim_customers`
- `gold.dim_products`
- `gold.dim_sellers`
- `gold.dim_date`

### Fact

- `gold.fact_order_items`

### Fact grain

One record represents one order item, identified by the combination of `order_id` and `order_item_id`.

Primary-key, foreign-key and index constraints support data consistency and analytical access.

## 6. Rejected Records and Duplicate Handling

The project includes a centralized Silver rejected-record table:

`silver.rejected_records`

It stores:

- Source table
- Record key
- Rejection reason
- Original record data in JSONB
- Rejection timestamp

The ingestion process also handles duplicate source keys. During the tested ingestion run, the geolocation file contained 258,816 duplicate rows removed during ingestion, and the reviews file contained 396 duplicate rows rejected.

These figures describe the tested source ingestion, not a universal expected count for every run.

## 7. Validation and Monitoring Results

The successful Airflow execution demonstrated:

- Successful Bronze ingestion.
- Successful Silver transformation.
- Successful Gold dimensional modelling.
- Successful execution of all six configured data quality checks.
- Successful reporting of selected raw, Silver and Gold table row counts.
- Successful execution of the analytical SQL task.

The actual execution evidence is available in:

`docs/screenshots/04_data_quality.png`

## 8. Known Limitations

1. The current Airflow quality task prints validation results and selected row counts to task logs. It does not currently persist those individual results into `audit.data_quality_log`.
2. Silver and Gold schemas are rebuilt when their SQL transformation scripts run. Incremental loading is implemented in the Bronze ingestion layer, not in the downstream transformations.
3. The configured quality checks cover selected critical fields. They are not an exhaustive validation of every column in every source table.
4. Rejected records are stored in Silver for the implemented rejection conditions. Not every possible source-data issue has a dedicated rejection rule.
5. Referential and business-rule checks can be expanded as the pipeline evolves.

## 9. Potential Future Improvements

- Persist every quality result into `audit.data_quality_log`.
- Add configurable warning thresholds.
- Expand null, range, uniqueness and referential-integrity checks.
- Implement incremental Silver and Gold transformations.
- Add automated unit and integration tests.
- Introduce a dashboard for monitoring data quality trends.
