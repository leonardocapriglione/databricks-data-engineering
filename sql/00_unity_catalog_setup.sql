-- Unity Catalog setup for the Medallion case study (Databricks SQL).
-- Replace `case_study` and the group names with values from your own workspace.
-- Review privileges before running in a shared environment.

CREATE CATALOG IF NOT EXISTS case_study
  COMMENT 'Synthetic-data Medallion case study';

CREATE SCHEMA IF NOT EXISTS case_study.bronze COMMENT 'Raw landed data';
CREATE SCHEMA IF NOT EXISTS case_study.silver COMMENT 'Typed, deduplicated, validated data';
CREATE SCHEMA IF NOT EXISTS case_study.gold   COMMENT 'Business-ready aggregates';

-- Example access model: engineers write all layers, analysts read Gold only.
-- GRANT USE CATALOG ON CATALOG case_study TO `data_engineers`;
-- GRANT ALL PRIVILEGES ON SCHEMA case_study.bronze TO `data_engineers`;
-- GRANT ALL PRIVILEGES ON SCHEMA case_study.silver TO `data_engineers`;
-- GRANT ALL PRIVILEGES ON SCHEMA case_study.gold   TO `data_engineers`;
-- GRANT USE CATALOG ON CATALOG case_study TO `analysts`;
-- GRANT USE SCHEMA, SELECT ON SCHEMA case_study.gold TO `analysts`;
