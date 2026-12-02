
-- ============================================================
-- Türkiye Weather & Air Quality Data Engineering Pipeline
-- 05: Bronze Layer
-- ============================================================

USE ROLE SYSADMIN;

USE DATABASE TURKIYE_ENVIRONMENT_DB;

USE SCHEMA BRONZE;

ALTER SESSION SET TIMEZONE = 'UTC';

-- ------------------------------------------------------------
-- 1. Geographic reference data
-- Grain: one row per source reference file
-- ------------------------------------------------------------

CREATE TABLE IF NOT EXISTS RAW_PROVINCES (

    FILE_ID                 VARCHAR(64) NOT NULL,
    SOURCE_PROVIDER         VARCHAR(64) NOT NULL,

    LOCAL_RELATIVE_PATH     VARCHAR NOT NULL,
    STAGE_PATH              VARCHAR NOT NULL,

    SHA256                  VARCHAR(64) NOT NULL,
    FILE_SIZE_BYTES         NUMBER(38,0) NOT NULL,

    RUN_ID                  VARCHAR(64) NOT NULL,

    VALIDATED_AT            TIMESTAMP_LTZ,

    LOADED_AT               TIMESTAMP_LTZ NOT NULL
                            DEFAULT CURRENT_TIMESTAMP(),

    PAYLOAD                 VARIANT NOT NULL,

    CONSTRAINT PK_RAW_PROVINCES
        PRIMARY KEY (FILE_ID),

    CONSTRAINT UQ_RAW_PROVINCES_PATH
        UNIQUE (LOCAL_RELATIVE_PATH)

)
COMMENT = 'Original geographic reference JSON documents';


-- ------------------------------------------------------------
-- 2. ERA5 historical weather data
-- Grain: one row per validated source file
-- ------------------------------------------------------------

CREATE TABLE IF NOT EXISTS RAW_WEATHER (

    FILE_ID                 VARCHAR(64) NOT NULL,

    SOURCE_PROVIDER         VARCHAR(64) NOT NULL,
    SOURCE_MODEL            VARCHAR(64) NOT NULL,

    PROVINCE_ID             NUMBER(10,0) NOT NULL,

    INTERVAL_START          DATE NOT NULL,
    INTERVAL_END            DATE NOT NULL,

    LOCAL_RELATIVE_PATH     VARCHAR NOT NULL,
    STAGE_PATH              VARCHAR NOT NULL,

    SHA256                  VARCHAR(64) NOT NULL,
    FILE_SIZE_BYTES         NUMBER(38,0) NOT NULL,

    EXPECTED_HOURLY_ROWS    NUMBER(38,0) NOT NULL,

    RUN_ID                  VARCHAR(64) NOT NULL,

    VALIDATED_AT            TIMESTAMP_LTZ,

    LOADED_AT               TIMESTAMP_LTZ NOT NULL
                            DEFAULT CURRENT_TIMESTAMP(),

    PAYLOAD                 VARIANT NOT NULL,

    CONSTRAINT PK_RAW_WEATHER
        PRIMARY KEY (FILE_ID),

    CONSTRAINT UQ_RAW_WEATHER_PATH
        UNIQUE (LOCAL_RELATIVE_PATH)

)
COMMENT = 'Original ERA5 hourly weather JSON documents';


-- ------------------------------------------------------------
-- 3. CAMS Europe historical air quality data
-- Grain: one row per validated source file
-- ------------------------------------------------------------

CREATE TABLE IF NOT EXISTS RAW_AIR_QUALITY (

    FILE_ID                 VARCHAR(64) NOT NULL,

    SOURCE_PROVIDER         VARCHAR(64) NOT NULL,
    SOURCE_MODEL            VARCHAR(64) NOT NULL,

    PROVINCE_ID             NUMBER(10,0) NOT NULL,

    INTERVAL_START          DATE NOT NULL,
    INTERVAL_END            DATE NOT NULL,

    LOCAL_RELATIVE_PATH     VARCHAR NOT NULL,
    STAGE_PATH              VARCHAR NOT NULL,

    SHA256                  VARCHAR(64) NOT NULL,
    FILE_SIZE_BYTES         NUMBER(38,0) NOT NULL,

    EXPECTED_HOURLY_ROWS    NUMBER(38,0) NOT NULL,

    RUN_ID                  VARCHAR(64) NOT NULL,

    VALIDATED_AT            TIMESTAMP_LTZ,

    LOADED_AT               TIMESTAMP_LTZ NOT NULL
                            DEFAULT CURRENT_TIMESTAMP(),

    PAYLOAD                 VARIANT NOT NULL,

    CONSTRAINT PK_RAW_AIR_QUALITY
        PRIMARY KEY (FILE_ID),

    CONSTRAINT UQ_RAW_AIR_QUALITY_PATH
        UNIQUE (LOCAL_RELATIVE_PATH)

)
COMMENT = 'Original CAMS Europe hourly air quality JSON documents';


-- ------------------------------------------------------------
-- 4. Infrastructure verification
-- ------------------------------------------------------------

SHOW TABLES IN SCHEMA TURKIYE_ENVIRONMENT_DB.BRONZE;

DESC TABLE RAW_PROVINCES;

DESC TABLE RAW_WEATHER;

DESC TABLE RAW_AIR_QUALITY;
