
-- ============================================================
-- Türkiye Weather & Air Quality Data Engineering Pipeline
-- 01: Snowflake Foundation
-- ============================================================

-- ------------------------------------------------------------
-- 1. Administrative context
-- ------------------------------------------------------------

USE ROLE SYSADMIN;

ALTER SESSION SET TIMEZONE = 'UTC';

-- ------------------------------------------------------------
-- 2. Dedicated compute warehouse
-- ------------------------------------------------------------

CREATE WAREHOUSE IF NOT EXISTS ENVIRONMENT_WH
    WAREHOUSE_TYPE = 'STANDARD'
    WAREHOUSE_SIZE = 'XSMALL'
    MIN_CLUSTER_COUNT = 1
    MAX_CLUSTER_COUNT = 1
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE
    COMMENT = 'Environmental data pipeline compute warehouse';

-- ------------------------------------------------------------
-- 3. Project database
-- ------------------------------------------------------------

CREATE DATABASE IF NOT EXISTS TURKIYE_ENVIRONMENT_DB
    DATA_RETENTION_TIME_IN_DAYS = 1
    COMMENT = 'Turkiye weather and air quality data platform';

-- ------------------------------------------------------------
-- 4. Medallion architecture
-- ------------------------------------------------------------

CREATE SCHEMA IF NOT EXISTS TURKIYE_ENVIRONMENT_DB.BRONZE
    COMMENT = 'Immutable raw source payloads and metadata';

CREATE SCHEMA IF NOT EXISTS TURKIYE_ENVIRONMENT_DB.SILVER
    COMMENT = 'Validated and standardized environmental records';

CREATE SCHEMA IF NOT EXISTS TURKIYE_ENVIRONMENT_DB.GOLD
    COMMENT = 'Analytics-ready environmental data models';

-- ------------------------------------------------------------
-- 5. Operational metadata
-- ------------------------------------------------------------

CREATE SCHEMA IF NOT EXISTS TURKIYE_ENVIRONMENT_DB.CONTROL
    COMMENT = 'Loading history, checkpoints and execution metadata';

-- ------------------------------------------------------------
-- 6. Compute cost protection
-- ------------------------------------------------------------

USE ROLE ACCOUNTADMIN;

CREATE RESOURCE MONITOR IF NOT EXISTS ENVIRONMENT_MONITOR
    WITH CREDIT_QUOTA = 20
    FREQUENCY = MONTHLY
    START_TIMESTAMP = IMMEDIATELY
    TRIGGERS
        ON 80 PERCENT DO NOTIFY
        ON 100 PERCENT DO SUSPEND
        ON 110 PERCENT DO SUSPEND_IMMEDIATE;

ALTER WAREHOUSE ENVIRONMENT_WH
    SET RESOURCE_MONITOR = ENVIRONMENT_MONITOR;

-- ------------------------------------------------------------
-- 7. Verification
-- ------------------------------------------------------------

SHOW WAREHOUSES LIKE 'ENVIRONMENT_WH';

SHOW DATABASES LIKE 'TURKIYE_ENVIRONMENT_DB';

SHOW SCHEMAS IN DATABASE TURKIYE_ENVIRONMENT_DB;

SHOW RESOURCE MONITORS LIKE 'ENVIRONMENT_MONITOR';
    