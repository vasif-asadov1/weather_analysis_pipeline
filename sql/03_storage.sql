
-- ============================================================
-- Türkiye Weather & Air Quality Data Engineering Pipeline
-- 03: Raw Storage Infrastructure
-- ============================================================

USE ROLE SYSADMIN;

USE DATABASE TURKIYE_ENVIRONMENT_DB;

USE SCHEMA BRONZE;

ALTER SESSION SET TIMEZONE = 'UTC';

-- ------------------------------------------------------------
-- 1. Raw JSON file format
-- ------------------------------------------------------------

CREATE FILE FORMAT IF NOT EXISTS RAW_JSON_FORMAT
    TYPE = JSON
    COMPRESSION = AUTO
    MULTI_LINE = TRUE
    STRIP_OUTER_ARRAY = FALSE
    STRIP_NULL_VALUES = FALSE
    ALLOW_DUPLICATE = FALSE
    REPLACE_INVALID_CHARACTERS = FALSE
    COMMENT = 'Preserve original environmental JSON structure';

-- ------------------------------------------------------------
-- 2. Permanent internal stage
-- ------------------------------------------------------------

CREATE STAGE IF NOT EXISTS RAW_DATA_STAGE
    FILE_FORMAT = (
        FORMAT_NAME =
        'TURKIYE_ENVIRONMENT_DB.BRONZE.RAW_JSON_FORMAT'
    )
    ENCRYPTION = (
        TYPE = 'SNOWFLAKE_SSE'
    )
    COMMENT = 'Permanent archive of validated environmental files';

-- ------------------------------------------------------------
-- 3. Verification
-- ------------------------------------------------------------

SHOW FILE FORMATS LIKE 'RAW_JSON_FORMAT'
    IN SCHEMA TURKIYE_ENVIRONMENT_DB.BRONZE;

DESC FILE FORMAT RAW_JSON_FORMAT;

SHOW STAGES LIKE 'RAW_DATA_STAGE'
    IN SCHEMA TURKIYE_ENVIRONMENT_DB.BRONZE;

DESC STAGE RAW_DATA_STAGE;

LIST @TURKIYE_ENVIRONMENT_DB.BRONZE.RAW_DATA_STAGE;
