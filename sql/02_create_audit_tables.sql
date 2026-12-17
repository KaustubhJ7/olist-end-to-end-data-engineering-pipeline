
-- =====================================================
-- 1. Pipeline execution tracking
-- =====================================================

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline_name VARCHAR(100) NOT NULL,
    start_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    end_time TIMESTAMP,
    status VARCHAR(20) NOT NULL DEFAULT 'RUNNING',
    error_message TEXT,

    CONSTRAINT chk_pipeline_status
        CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED'))
);


-- =====================================================
-- 2. Source file ingestion tracking
-- =====================================================

CREATE TABLE IF NOT EXISTS audit.file_ingestion_log (
    ingestion_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES audit.pipeline_runs(run_id),
    source_file VARCHAR(255) NOT NULL,
    source_rows BIGINT NOT NULL DEFAULT 0,
    inserted_rows BIGINT NOT NULL DEFAULT 0,
    updated_rows BIGINT NOT NULL DEFAULT 0,
    rejected_rows BIGINT NOT NULL DEFAULT 0,
    file_checksum VARCHAR(64),
    ingestion_status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    ingestion_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT chk_ingestion_status
        CHECK (ingestion_status IN ('PENDING', 'SUCCESS', 'FAILED'))
);


-- =====================================================
-- 3. Data quality monitoring
-- =====================================================

CREATE TABLE IF NOT EXISTS audit.data_quality_log (
    quality_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES audit.pipeline_runs(run_id),
    table_name VARCHAR(100) NOT NULL,
    check_name VARCHAR(150) NOT NULL,
    total_records BIGINT NOT NULL DEFAULT 0,
    failed_records BIGINT NOT NULL DEFAULT 0,
    check_status VARCHAR(20) NOT NULL,
    details TEXT,
    checked_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT chk_quality_status
        CHECK (check_status IN ('PASSED', 'FAILED', 'WARNING'))
);


-- =====================================================
-- 4. Verify audit tables
-- =====================================================

SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'audit'
ORDER BY table_name;
