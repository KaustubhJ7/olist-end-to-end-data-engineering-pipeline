-- Create project schemas

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS audit;

-- Verify created schemas

SELECT schema_name
FROM information_schema.schemata
WHERE schema_name IN ('raw', 'silver', 'gold', 'audit')
ORDER BY schema_name;