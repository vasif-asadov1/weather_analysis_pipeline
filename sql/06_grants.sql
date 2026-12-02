
-- ============================================================
-- Türkiye Weather & Air Quality Data Engineering Pipeline
-- 06: Object Permissions and Service Identities
-- ============================================================

USE ROLE SECURITYADMIN;

-- ------------------------------------------------------------
-- 1. Loader: internal stage permissions
-- ------------------------------------------------------------

GRANT READ ON STAGE
    TURKIYE_ENVIRONMENT_DB.BRONZE.RAW_DATA_STAGE
    TO ROLE ENV_LOADER_ROLE;

GRANT WRITE ON STAGE
    TURKIYE_ENVIRONMENT_DB.BRONZE.RAW_DATA_STAGE
    TO ROLE ENV_LOADER_ROLE;

GRANT USAGE ON FILE FORMAT
    TURKIYE_ENVIRONMENT_DB.BRONZE.RAW_JSON_FORMAT
    TO ROLE ENV_LOADER_ROLE;

-- ------------------------------------------------------------
-- 2. Loader: Bronze table permissions
-- ------------------------------------------------------------

GRANT SELECT, INSERT ON TABLE
    TURKIYE_ENVIRONMENT_DB.BRONZE.RAW_PROVINCES
    TO ROLE ENV_LOADER_ROLE;

GRANT SELECT, INSERT ON TABLE
    TURKIYE_ENVIRONMENT_DB.BRONZE.RAW_WEATHER
    TO ROLE ENV_LOADER_ROLE;

GRANT SELECT, INSERT ON TABLE
    TURKIYE_ENVIRONMENT_DB.BRONZE.RAW_AIR_QUALITY
    TO ROLE ENV_LOADER_ROLE;

-- ------------------------------------------------------------
-- 3. Loader: operational metadata
-- ------------------------------------------------------------

GRANT SELECT, INSERT, UPDATE ON TABLE
    TURKIYE_ENVIRONMENT_DB.CONTROL.PIPELINE_RUNS
    TO ROLE ENV_LOADER_ROLE;

GRANT SELECT, INSERT ON TABLE
    TURKIYE_ENVIRONMENT_DB.CONTROL.FILE_LOAD_HISTORY
    TO ROLE ENV_LOADER_ROLE;

GRANT SELECT, INSERT, UPDATE ON TABLE
    TURKIYE_ENVIRONMENT_DB.CONTROL.FILE_LOAD_ATTEMPTS
    TO ROLE ENV_LOADER_ROLE;

-- ------------------------------------------------------------
-- 4. Transformer: read-only Bronze access
-- ------------------------------------------------------------

GRANT SELECT ON TABLE
    TURKIYE_ENVIRONMENT_DB.BRONZE.RAW_PROVINCES
    TO ROLE ENV_TRANSFORMER_ROLE;

GRANT SELECT ON TABLE
    TURKIYE_ENVIRONMENT_DB.BRONZE.RAW_WEATHER
    TO ROLE ENV_TRANSFORMER_ROLE;

GRANT SELECT ON TABLE
    TURKIYE_ENVIRONMENT_DB.BRONZE.RAW_AIR_QUALITY
    TO ROLE ENV_TRANSFORMER_ROLE;

-- ------------------------------------------------------------
-- 5. Transformer: operational metadata
-- ------------------------------------------------------------

GRANT SELECT ON TABLE
    TURKIYE_ENVIRONMENT_DB.CONTROL.FILE_LOAD_HISTORY
    TO ROLE ENV_TRANSFORMER_ROLE;

GRANT SELECT, INSERT, UPDATE ON TABLE
    TURKIYE_ENVIRONMENT_DB.CONTROL.PIPELINE_RUNS
    TO ROLE ENV_TRANSFORMER_ROLE;

GRANT SELECT, INSERT ON TABLE
    TURKIYE_ENVIRONMENT_DB.CONTROL.TRANSFORMATION_HISTORY
    TO ROLE ENV_TRANSFORMER_ROLE;

-- ------------------------------------------------------------
-- 6. Dedicated service identities
-- ------------------------------------------------------------

CREATE USER IF NOT EXISTS ENV_LOADER_SVC
    TYPE = SERVICE
    DEFAULT_ROLE = ENV_LOADER_ROLE
    DEFAULT_WAREHOUSE = ENVIRONMENT_WH
    DEFAULT_NAMESPACE = 'TURKIYE_ENVIRONMENT_DB.BRONZE'
    DEFAULT_SECONDARY_ROLES = ()
    COMMENT = 'Automated environmental raw data loader';

CREATE USER IF NOT EXISTS ENV_TRANSFORMER_SVC
    TYPE = SERVICE
    DEFAULT_ROLE = ENV_TRANSFORMER_ROLE
    DEFAULT_WAREHOUSE = ENVIRONMENT_WH
    DEFAULT_NAMESPACE = 'TURKIYE_ENVIRONMENT_DB.SILVER'
    DEFAULT_SECONDARY_ROLES = ()
    COMMENT = 'Automated dbt environmental transformations';

CREATE USER IF NOT EXISTS ENV_READER_SVC
    TYPE = SERVICE
    DEFAULT_ROLE = ENV_READER_ROLE
    DEFAULT_WAREHOUSE = ENVIRONMENT_WH
    DEFAULT_NAMESPACE = 'TURKIYE_ENVIRONMENT_DB.GOLD'
    DEFAULT_SECONDARY_ROLES = ()
    COMMENT = 'Read-only environmental analytics application';

-- ------------------------------------------------------------
-- 7. Assign roles to service identities
-- ------------------------------------------------------------

GRANT ROLE ENV_LOADER_ROLE
    TO USER ENV_LOADER_SVC;

GRANT ROLE ENV_TRANSFORMER_ROLE
    TO USER ENV_TRANSFORMER_SVC;

GRANT ROLE ENV_READER_ROLE
    TO USER ENV_READER_SVC;

-- ------------------------------------------------------------
-- 8. Verification
-- ------------------------------------------------------------

SHOW USERS LIKE 'ENV_%_SVC';

SHOW GRANTS TO USER ENV_LOADER_SVC;

SHOW GRANTS TO USER ENV_TRANSFORMER_SVC;

SHOW GRANTS TO USER ENV_READER_SVC;

SHOW GRANTS TO ROLE ENV_LOADER_ROLE;

SHOW GRANTS TO ROLE ENV_TRANSFORMER_ROLE;

SHOW GRANTS TO ROLE ENV_READER_ROLE;
