
-- ============================================================
-- Türkiye Weather & Air Quality Data Engineering Pipeline
-- 04: Operational Metadata and State Management
-- ============================================================

USE ROLE SYSADMIN;

USE DATABASE TURKIYE_ENVIRONMENT_DB;

USE SCHEMA CONTROL;

ALTER SESSION SET TIMEZONE = 'UTC';

-- ------------------------------------------------------------
-- 1. Pipeline execution history
-- ------------------------------------------------------------

CREATE TABLE IF NOT EXISTS PIPELINE_RUNS (

    RUN_ID                  VARCHAR(64) NOT NULL,
    PIPELINE_NAME           VARCHAR(128) NOT NULL,
    TRIGGER_TYPE            VARCHAR(32) NOT NULL,

    STATUS                  VARCHAR(32) NOT NULL
                            DEFAULT 'RUNNING',

    STARTED_AT              TIMESTAMP_LTZ NOT NULL
                            DEFAULT CURRENT_TIMESTAMP(),

    FINISHED_AT             TIMESTAMP_LTZ,

    FILES_DISCOVERED        NUMBER(38,0) DEFAULT 0,
    FILES_LOADED            NUMBER(38,0) DEFAULT 0,
    FILES_SKIPPED           NUMBER(38,0) DEFAULT 0,
    FILES_FAILED            NUMBER(38,0) DEFAULT 0,

    ERROR_MESSAGE           VARCHAR,
    EXECUTION_METADATA      VARIANT,

    CONSTRAINT PK_PIPELINE_RUNS
        PRIMARY KEY (RUN_ID)

)
COMMENT = 'Persistent history of pipeline executions';


-- ------------------------------------------------------------
-- 2. Permanent successful file loading registry
-- ------------------------------------------------------------

CREATE TABLE IF NOT EXISTS FILE_LOAD_HISTORY (

    FILE_ID                 VARCHAR(64) NOT NULL,

    SOURCE_NAME             VARCHAR(32) NOT NULL,
    SOURCE_PROVIDER         VARCHAR(64) NOT NULL,
    SOURCE_MODEL            VARCHAR(64),

    PROVINCE_ID             NUMBER(10,0),

    INTERVAL_START          DATE,
    INTERVAL_END            DATE,

    LOCAL_RELATIVE_PATH     VARCHAR NOT NULL,
    STAGE_PATH              VARCHAR NOT NULL,

    SHA256                  VARCHAR(64) NOT NULL,
    FILE_SIZE_BYTES         NUMBER(38,0) NOT NULL,

    EXPECTED_HOURLY_ROWS    NUMBER(38,0),

    TARGET_TABLE            VARCHAR NOT NULL,

    RUN_ID                  VARCHAR(64) NOT NULL,

    VALIDATED_AT            TIMESTAMP_LTZ,

    LOADED_AT               TIMESTAMP_LTZ NOT NULL
                            DEFAULT CURRENT_TIMESTAMP(),

    LOAD_QUERY_ID           VARCHAR(128),

    CONSTRAINT PK_FILE_LOAD_HISTORY
        PRIMARY KEY (FILE_ID),

    CONSTRAINT UQ_FILE_LOAD_PATH
        UNIQUE (LOCAL_RELATIVE_PATH),

    CONSTRAINT FK_FILE_LOAD_RUN
        FOREIGN KEY (RUN_ID)
        REFERENCES PIPELINE_RUNS (RUN_ID)

)
COMMENT = 'Permanent registry of successfully loaded source files';


-- ------------------------------------------------------------
-- 3. File loading attempt history
-- ------------------------------------------------------------

CREATE TABLE IF NOT EXISTS FILE_LOAD_ATTEMPTS (

    ATTEMPT_ID              VARCHAR(64) NOT NULL,
    RUN_ID                  VARCHAR(64) NOT NULL,

    FILE_ID                 VARCHAR(64) NOT NULL,
    SOURCE_NAME             VARCHAR(32) NOT NULL,
    LOCAL_RELATIVE_PATH     VARCHAR NOT NULL,

    STATUS                  VARCHAR(32) NOT NULL
                            DEFAULT 'RUNNING',

    STARTED_AT              TIMESTAMP_LTZ NOT NULL
                            DEFAULT CURRENT_TIMESTAMP(),

    FINISHED_AT             TIMESTAMP_LTZ,

    ERROR_TYPE              VARCHAR(128),
    ERROR_MESSAGE           VARCHAR,
    QUERY_ID                VARCHAR(128),

    CONSTRAINT PK_FILE_LOAD_ATTEMPTS
        PRIMARY KEY (ATTEMPT_ID),

    CONSTRAINT FK_FILE_ATTEMPT_RUN
        FOREIGN KEY (RUN_ID)
        REFERENCES PIPELINE_RUNS (RUN_ID)

)
COMMENT = 'Audit history of individual file loading attempts';


-- ------------------------------------------------------------
-- 4. Downstream transformation checkpoints
-- ------------------------------------------------------------

CREATE TABLE IF NOT EXISTS TRANSFORMATION_HISTORY (

    FILE_ID                 VARCHAR(64) NOT NULL,
    MODEL_NAME              VARCHAR(256) NOT NULL,
    MODEL_VERSION           VARCHAR(128) NOT NULL,

    RUN_ID                  VARCHAR(64) NOT NULL,

    PROCESSED_AT            TIMESTAMP_LTZ NOT NULL
                            DEFAULT CURRENT_TIMESTAMP(),

    ROWS_PROCESSED          NUMBER(38,0),
    QUERY_ID                VARCHAR(128),

    CONSTRAINT PK_TRANSFORMATION_HISTORY
        PRIMARY KEY (
            FILE_ID,
            MODEL_NAME,
            MODEL_VERSION
        ),

    CONSTRAINT FK_TRANSFORMATION_FILE
        FOREIGN KEY (FILE_ID)
        REFERENCES FILE_LOAD_HISTORY (FILE_ID),

    CONSTRAINT FK_TRANSFORMATION_RUN
        FOREIGN KEY (RUN_ID)
        REFERENCES PIPELINE_RUNS (RUN_ID)

)
COMMENT = 'Successful file-level downstream transformation checkpoints';


-- ------------------------------------------------------------
-- 5. Infrastructure verification
-- ------------------------------------------------------------

SHOW TABLES IN SCHEMA TURKIYE_ENVIRONMENT_DB.CONTROL;

DESC TABLE PIPELINE_RUNS;


DESC TABLE FILE_LOAD_HISTORY;

DESC TABLE FILE_LOAD_ATTEMPTS;

DESC TABLE TRANSFORMATION_HISTORY;