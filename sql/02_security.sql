
-- ============================================================
-- Türkiye Weather & Air Quality Data Engineering Pipeline
-- 02: Security and Role-Based Access Control
-- ============================================================

USE ROLE SECURITYADMIN;

-- ------------------------------------------------------------
-- 1. Create application roles
-- ------------------------------------------------------------

CREATE ROLE IF NOT EXISTS ENV_LOADER_ROLE
    COMMENT = 'Environmental raw data loading';

CREATE ROLE IF NOT EXISTS ENV_TRANSFORMER_ROLE
    COMMENT = 'dbt environmental data transformations';

CREATE ROLE IF NOT EXISTS ENV_READER_ROLE
    COMMENT = 'Read-only analytical access';

-- ------------------------------------------------------------
-- 2. Establish role hierarchy
-- ------------------------------------------------------------

GRANT ROLE ENV_LOADER_ROLE TO ROLE SYSADMIN;

GRANT ROLE ENV_TRANSFORMER_ROLE TO ROLE SYSADMIN;

GRANT ROLE ENV_READER_ROLE TO ROLE SYSADMIN;

-- ------------------------------------------------------------
-- 3. Warehouse access
-- ------------------------------------------------------------

GRANT USAGE ON WAREHOUSE ENVIRONMENT_WH
    TO ROLE ENV_LOADER_ROLE;

GRANT USAGE ON WAREHOUSE ENVIRONMENT_WH
    TO ROLE ENV_TRANSFORMER_ROLE;

GRANT USAGE ON WAREHOUSE ENVIRONMENT_WH
    TO ROLE ENV_READER_ROLE;

-- ------------------------------------------------------------
-- 4. Database access
-- ------------------------------------------------------------

GRANT USAGE ON DATABASE TURKIYE_ENVIRONMENT_DB
    TO ROLE ENV_LOADER_ROLE;

GRANT USAGE ON DATABASE TURKIYE_ENVIRONMENT_DB
    TO ROLE ENV_TRANSFORMER_ROLE;

GRANT USAGE ON DATABASE TURKIYE_ENVIRONMENT_DB
    TO ROLE ENV_READER_ROLE;

-- ------------------------------------------------------------
-- 5. Loader schema access
-- ------------------------------------------------------------

GRANT USAGE ON SCHEMA TURKIYE_ENVIRONMENT_DB.BRONZE
    TO ROLE ENV_LOADER_ROLE;

GRANT USAGE ON SCHEMA TURKIYE_ENVIRONMENT_DB.CONTROL
    TO ROLE ENV_LOADER_ROLE;

-- ------------------------------------------------------------
-- 6. Transformer schema access
-- ------------------------------------------------------------

GRANT USAGE ON SCHEMA TURKIYE_ENVIRONMENT_DB.BRONZE
    TO ROLE ENV_TRANSFORMER_ROLE;

GRANT USAGE ON SCHEMA TURKIYE_ENVIRONMENT_DB.SILVER
    TO ROLE ENV_TRANSFORMER_ROLE;

GRANT USAGE ON SCHEMA TURKIYE_ENVIRONMENT_DB.GOLD
    TO ROLE ENV_TRANSFORMER_ROLE;

GRANT USAGE ON SCHEMA TURKIYE_ENVIRONMENT_DB.CONTROL
    TO ROLE ENV_TRANSFORMER_ROLE;

-- dbt must be able to create its own models.

GRANT CREATE TABLE, CREATE VIEW
    ON SCHEMA TURKIYE_ENVIRONMENT_DB.SILVER
    TO ROLE ENV_TRANSFORMER_ROLE;

GRANT CREATE TABLE, CREATE VIEW
    ON SCHEMA TURKIYE_ENVIRONMENT_DB.GOLD
    TO ROLE ENV_TRANSFORMER_ROLE;

-- ------------------------------------------------------------
-- 7. Reader schema access
-- ------------------------------------------------------------

GRANT USAGE ON SCHEMA TURKIYE_ENVIRONMENT_DB.GOLD
    TO ROLE ENV_READER_ROLE;

-- Read existing analytical objects.

GRANT SELECT ON ALL TABLES
    IN SCHEMA TURKIYE_ENVIRONMENT_DB.GOLD
    TO ROLE ENV_READER_ROLE;

GRANT SELECT ON ALL VIEWS
    IN SCHEMA TURKIYE_ENVIRONMENT_DB.GOLD
    TO ROLE ENV_READER_ROLE;

-- Automatically read newly created analytical objects.

GRANT SELECT ON FUTURE TABLES
    IN SCHEMA TURKIYE_ENVIRONMENT_DB.GOLD
    TO ROLE ENV_READER_ROLE;

GRANT SELECT ON FUTURE VIEWS
    IN SCHEMA TURKIYE_ENVIRONMENT_DB.GOLD
    TO ROLE ENV_READER_ROLE;

-- ------------------------------------------------------------
-- 8. Verification
-- ------------------------------------------------------------

SHOW ROLES LIKE 'ENV_%_ROLE';

SHOW GRANTS TO ROLE ENV_LOADER_ROLE;

SHOW GRANTS TO ROLE ENV_TRANSFORMER_ROLE;

SHOW GRANTS TO ROLE ENV_READER_ROLE;

SHOW FUTURE GRANTS TO ROLE ENV_READER_ROLE;
