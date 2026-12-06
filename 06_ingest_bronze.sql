USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GITHUB_WH;
USE DATABASE GITHUB_ARCHIVE_DB;
USE SCHEMA BRONZE;

-- =====================================================================
-- Ingest Temporal Batch into Bronze Landing Table
-- =====================================================================
INSERT INTO bronze_github_events (
    event_id,
    event_type,
    event_timestamp,
    repo_id,
    repo_name,
    actor_id,
    actor_login,
    payload,
    source_batch_id
)
SELECT 
    id AS event_id,
    type AS event_type,
    created_at_timestamp::TIMESTAMP_NTZ AS event_timestamp,
    repo_id,
    repo_name,
    actor_id,
    actor_login,
    PARSE_JSON(payload) AS payload,
    'BATCH_DEMO_INGEST' AS source_batch_id
FROM SNOWFLAKE_PUBLIC_DATA_FREE.PUBLIC_DATA_FREE.GITHUB_EVENTS
WHERE created_at_timestamp >= '2025-06-01 00:00:00'::TIMESTAMP_TZ
  AND created_at_timestamp <  '2025-06-01 06:00:00'::TIMESTAMP_TZ
LIMIT 25000;
