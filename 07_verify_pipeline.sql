USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GITHUB_WH;
USE DATABASE GITHUB_ARCHIVE_DB;

-- Compare the total number of rows in Bronze and Silver.
SELECT 'BRONZE' AS layer, COUNT(*) AS row_count FROM GITHUB_ARCHIVE_DB.BRONZE.bronze_github_events
UNION ALL
SELECT 'SILVER' AS layer, COUNT(*) AS row_count FROM GITHUB_ARCHIVE_DB.SILVER.silver_github_events;

-- Find any event IDs that appear more than once in Silver.
SELECT event_id, COUNT(*) AS duplicate_count
FROM GITHUB_ARCHIVE_DB.SILVER.silver_github_events
GROUP BY event_id
HAVING COUNT(*) > 1;

-- Compare monthly Gold totals with Silver pushes, including rows with missing IDs.
-- Expect no differences once both tasks have processed all waiting rows.
WITH silver_pushes AS (
    SELECT DATE_TRUNC('month', event_timestamp::DATE) AS month_start, COUNT(*) AS push_count
    FROM GITHUB_ARCHIVE_DB.SILVER.silver_github_events
    WHERE event_type = 'PushEvent'
    GROUP BY month_start
),
gold_pushes AS (
    SELECT month_start, SUM(push_count) AS push_count
    FROM GITHUB_ARCHIVE_DB.GOLD.fact_repo_actor_monthly_pushes
    GROUP BY month_start
)
SELECT month_start, s.push_count AS silver_pushes, g.push_count AS gold_pushes
FROM silver_pushes s
FULL OUTER JOIN gold_pushes g USING (month_start)
WHERE s.push_count IS DISTINCT FROM g.push_count
ORDER BY month_start;

-- Count rows still waiting to be processed.
SELECT 'BRONZE_STREAM' AS stream_name, COUNT(*) AS pending_records
FROM GITHUB_ARCHIVE_DB.BRONZE.bronze_events_stream
UNION ALL
SELECT 'SILVER_STREAM' AS stream_name, COUNT(*) AS pending_records
FROM GITHUB_ARCHIVE_DB.SILVER.silver_events_stream;

-- Show recent task runs and any errors.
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
