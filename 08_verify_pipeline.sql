USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GITHUB_WH;
USE DATABASE GITHUB_ARCHIVE_DB;

-- 1. Layer-by-Layer Row Reconciliation
SELECT 'BRONZE' AS layer, COUNT(*) AS row_count FROM GITHUB_ARCHIVE_DB.BRONZE.bronze_github_events
UNION ALL
SELECT 'SILVER' AS layer, COUNT(*) AS row_count FROM GITHUB_ARCHIVE_DB.SILVER.silver_github_events
UNION ALL
SELECT 'GOLD_FACT_EVENTS' AS layer, SUM(total_events) AS row_count FROM GITHUB_ARCHIVE_DB.GOLD.fact_repo_velocity_daily;

-- Look for duplicates via primary key (Silver)
SELECT event_id, COUNT(*) AS duplicate_count
FROM GITHUB_ARCHIVE_DB.SILVER.silver_github_events
GROUP BY event_id
HAVING COUNT(*) > 1;

-- Ensure every daily fact row has a matching repository
SELECT COUNT(*) AS orphaned_fact_rows
FROM GITHUB_ARCHIVE_DB.GOLD.fact_repo_velocity_daily f
LEFT JOIN GITHUB_ARCHIVE_DB.GOLD.dim_repositories r 
  ON f.repo_id = r.repo_id
WHERE r.repo_id IS NULL;

-- Check that the streams have been fully used
SELECT 'BRONZE_STREAM' AS stream_name, COUNT(*) AS pending_records 
FROM GITHUB_ARCHIVE_DB.BRONZE.bronze_events_stream
UNION ALL
SELECT 'SILVER_STREAM' AS stream_name, COUNT(*) AS pending_records 
FROM GITHUB_ARCHIVE_DB.SILVER.silver_events_stream;

-- Show various data for error checking
SELECT 
    name,
    state,
    scheduled_time,
    completed_time,
    error_message
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
    SCHEDULED_TIME_RANGE_START => DATEADD('hour', -2, CURRENT_TIMESTAMP())
))
WHERE database_name = 'GITHUB_ARCHIVE_DB'
ORDER BY scheduled_time DESC;
