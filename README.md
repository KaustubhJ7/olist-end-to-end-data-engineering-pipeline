# Olist End-to-End Data Engineering Project

An end-to-end data engineering pipeline built using **Python, PostgreSQL, Docker and Apache Airflow**. The project processes Brazilian e-commerce data through a Medallion Architecture (Bronze, Silver and Gold), applies data quality checks, and prepares analytical datasets for business analysis.

![Pipeline Status](https://img.shields.io/badge/Pipeline-Successful-brightgreen)
![Python](https://img.shields.io/badge/Python-3.11-blue)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-blue)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10.5-017CEE)
![Docker](https://img.shields.io/badge/Docker-Enabled-2496ED)

---

## Project Overview

This project demonstrates how raw e-commerce data can be ingested, cleaned, transformed, modelled, and made ready for analytical queries through an orchestrated data pipeline.

The dataset contains information about customers, orders, products, sellers, payments, reviews, and geolocation.

**Key implementation highlights:**

- Ingested nine CSV source files into PostgreSQL.
- Implemented chunk-based ingestion and UPSERT logic.
- Created pipeline execution and file ingestion audit logs.
- Built Bronze, Silver and Gold data layers.
- Implemented data cleaning, type conversion, deduplication and validation.
- Designed a dimensional model using fact and dimension tables.
- Orchestrated the workflow using Apache Airflow.
- Created five analytical SQL queries.

## Architecture

```mermaid
flowchart TD
    A["Olist CSV Dataset"] --> B["Python Ingestion Script"]
    B --> C["Bronze Layer - PostgreSQL"]
    C --> D["Silver Layer - Cleaning and Validation"]
    D --> E["Gold Layer - Star Schema"]
    E --> F["Analytical SQL Queries"]

    G["Apache Airflow"] --> B
    G --> D
    G --> E
    G --> H["Data Quality Checks"]
    H --> F

    I["Audit Schema"] --- B
    I --- G
```

### Medallion Architecture

| Layer | Purpose | Implementation |
|---|---|---|
| Bronze | Store source data | Raw PostgreSQL tables |
| Silver | Clean and standardize data | Typed and validated tables |
| Gold | Prepare analytical datasets | Fact and dimension tables |

### Pipeline Workflow

The Airflow DAG executes five sequential tasks:

1. `ingest_bronze` � Ingests CSV files into PostgreSQL.
2. `build_silver` � Cleans and transforms Bronze data.
3. `build_gold` � Creates the dimensional model.
4. `validate_pipeline` � Executes data quality checks and reports row counts.
5. `run_analytical_queries` � Executes analytical SQL statements.

---

## Technology Stack

| Technology | Usage |
|---|---|
| Python 3.11 | Data ingestion and processing |
| Pandas | CSV processing |
| SQLAlchemy | Database connectivity and UPSERT operations |
| PostgreSQL 16 | Data storage and transformation |
| SQL | Data cleaning, modelling and analysis |
| Apache Airflow 2.10.5 | Workflow orchestration |
| Docker | Containerization |
| PowerShell | Local project execution |

## Source Dataset

**Brazilian E-Commerce Public Dataset by Olist**

Source: [Kaggle - Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

The dataset contains nine CSV files covering customers, geolocation, orders, order items, payments, reviews, products, sellers and product category translations.

The raw dataset files are not included in this repository. Download them from Kaggle and place the CSV files in `data/raw/` using their original filenames.

## Data Ingestion and Incremental Loading

The ingestion script (`scripts/ingest_raw.py`) processes CSV files in chunks to avoid loading entire datasets into memory.

Key implementation details:

- Chunk-based ingestion with a configurable chunk size.
- PostgreSQL UPSERT operations to handle existing records.
- Primary-key conflict handling.
- `IS DISTINCT FROM` comparisons to avoid unnecessary updates to unchanged records.
- SHA256-based row hashing for geolocation records without a natural unique key.
- Duplicate handling within incoming chunks.
- File checksums and ingestion statistics.
- Pipeline and file-level audit logging.

The Bronze layer supports incremental inserts and updates. Silver and Gold transformation scripts currently rebuild their respective schemas when executed.

## Data Modelling

The Gold layer follows a star-schema design.

**Dimension tables:**

- `gold.dim_customers`
- `gold.dim_products`
- `gold.dim_sellers`
- `gold.dim_date`

**Fact table:**

- `gold.fact_order_items`

**Fact table grain:** One row per order item, uniquely identified by `order_id` and `order_item_id`.

The fact table contains purchase date, customer, product, seller, order status, price, freight value and total item value.

Payments and reviews are kept out of the item-level fact table to avoid multiplying fact rows through one-to-many joins.

## Data Quality and Monitoring

The project includes:

- Missing-value checks.
- Duplicate handling.
- Data type conversion and invalid-value handling.
- Rejected-record tracking in the Silver layer.
- Validation of purchase dates, prices, product IDs, seller IDs, customer IDs and review scores.
- Pipeline execution and file ingestion audit tables.
- Row-count reporting through Airflow task logs.

See [DATA_QUALITY.md](DATA_QUALITY.md) for validation details and known limitations.

## Airflow Orchestration

The workflow is defined in `dags/olist_pipeline.py`.

Configuration includes:

- Sequential task execution.
- Two retries for failed tasks.
- Maximum one active DAG run.
- Daily schedule at 2:00 AM in the DAG's Asia/Kolkata timezone.
- Airflow task logs for monitoring execution and validation results.

### Successful Pipeline Execution

The following screenshots show the actual successful execution of the pipeline.

#### 1. Airflow DAG Overview

![Airflow DAG Overview](docs/screenshots/01_dag_overview.png)

#### 2. Successful Pipeline Execution

![Successful Airflow Grid](docs/screenshots/02_successful_grid.png)

#### 3. Bronze Layer Ingestion

![Bronze Ingestion Logs](docs/screenshots/03_bronze_ingestion.png)

#### 4. Data Quality Validation

![Data Quality Logs](docs/screenshots/04_data_quality.png)

## Analytical SQL

Five analytical queries are included in [`queries.sql`](queries.sql):

1. Monthly revenue and order trends.
2. Top product categories by revenue.
3. Top sellers by revenue.
4. Payment method distribution.
5. Delivery performance analysis.

These queries demonstrate aggregation, joins, grouping, ordering and business-oriented analysis.

## Repository Structure

```text
DataEngineering/
�
+-- config/
�   +-- airflow_start.py
�
+-- dags/
�   +-- olist_pipeline.py
�
+-- data/
�   +-- raw/                  # Downloaded source CSV files
�
+-- docs/
�   +-- screenshots/
�       +-- 01_dag_overview.png
�       +-- 02_successful_grid.png
�       +-- 03_bronze_ingestion.png
�       +-- 04_data_quality.png
�
+-- scripts/
�   +-- ingest_raw.py
�   +-- inspect_source.py
�   +-- run_sql.py
�   +-- test_connection.py
�   +-- verify_audit.py
�   +-- verify_database.py
�
+-- sql/
�   +-- 01_create_schemas.sql
�   +-- 02_create_audit_tables.sql
�   +-- 03_create_raw_tables.sql
�   +-- 04_create_silver.sql
�   +-- 05_create_gold.sql
�   +-- 06_analysis_queries.sql
�
+-- .env.example
+-- .gitignore
+-- docker-compose.yml
+-- Dockerfile.airflow
+-- DATA_QUALITY.md
+-- README.md
+-- queries.sql
```

## Local Setup

### Prerequisites

- Docker Desktop
- Python 3.11
- Git
- Kaggle account to download the dataset

### 1. Clone the repository

```powershell
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd DataEngineering
```

### 2. Download the dataset

Download the Olist dataset from Kaggle and place the nine CSV files in:

```text
data/raw/
```

### 3. Create the environment file

```powershell
Copy-Item .env.example .env
```

Update `.env` with your PostgreSQL credentials and connection settings. Generate the Airflow database URL using a properly URL-encoded password.

### 4. Start PostgreSQL

Create a persistent Docker volume:

```powershell
docker volume create olist_postgres_data
```

Start PostgreSQL:

```powershell
docker run -d --name postgres-db `
  -e POSTGRES_USER=datauser `
  -e POSTGRES_PASSWORD=YOUR_PASSWORD `
  -e POSTGRES_DB=olist_dw `
  -p 5432:5432 `
  -v olist_postgres_data:/var/lib/postgresql/data `
  postgres:16
```

Create the separate Airflow metadata database:

```powershell
docker exec postgres-db createdb -U datauser airflow
```

### 5. Create the Python environment

```powershell
python -m venv .venv
..venv\Scripts\Activate.ps1
pip install pandas python-dotenv sqlalchemy "psycopg[binary]" psycopg2-binary
```

### 6. Initialize the database

Execute the SQL scripts in order:

```powershell
python .\scripts\run_sql.py .\sql\01_create_schemas.sql
python .\scripts\run_sql.py .\sql\02_create_audit_tables.sql
python .\scripts\run_sql.py .\sql\03_create_raw_tables.sql
```

### 7. Run the Bronze ingestion

```powershell
python .\scripts\ingest_raw.py
```

### 8. Build Silver and Gold

```powershell
python .\scripts\run_sql.py .\sql\04_create_silver.sql
python .\scripts\run_sql.py .\sql\05_create_gold.sql
```

### 9. Run analytical queries

```powershell
python .\scripts\run_sql.py .\sql\06_analysis_queries.sql
```

### 10. Start Airflow

Ensure `.env` contains a valid `AIRFLOW_DB_URL` for the `airflow` metadata database, using the `host.docker.internal` hostname and URL-encoded credentials.

Build and start Airflow:

```powershell
docker compose up -d --build airflow
```

Access the Airflow UI:

```text
http://localhost:8080
```

Airflow standalone generates initial administrator credentials. Retrieve them from the container logs if needed:

```powershell
docker compose logs airflow
```

Unpause `olist_end_to_end_pipeline` in the Airflow UI and trigger a DAG run.

**Note:** PostgreSQL is a separate container in this setup; Docker Compose manages the Airflow container.

## Security

- Database credentials are stored in `.env`.
- `.env` is excluded from Git.
- `.env.example` contains placeholders only.
- Raw datasets and generated logs are excluded from Git.
- Never commit passwords, connection strings or other secrets.

## Future Improvements

- Add cloud-based storage and orchestration.
- Implement incremental transformations in Silver and Gold.
- Persist all data quality results into the audit quality log.
- Add automated tests and CI/CD.
- Integrate a BI dashboard for business reporting.

---

## Author

Developed as an end-to-end Data Engineering project using the Olist Brazilian E-Commerce dataset.
