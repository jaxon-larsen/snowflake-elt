USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GITHUB_WH;
USE DATABASE GITHUB_ARCHIVE_DB;
USE SCHEMA PUBLIC;

-- Keep a record of when each month finishes loading.
CREATE TABLE IF NOT EXISTS bronze_backfill_queue (
    window_start TIMESTAMP_TZ NOT NULL,
    window_end TIMESTAMP_TZ NOT NULL,
    completed_at TIMESTAMP_LTZ,
    inserted_events NUMBER,
    PRIMARY KEY (window_start, window_end)
);

-- Save the events and mark the month complete together so a retry can skip it.
EXECUTE IMMEDIATE $$
CREATE TASK IF NOT EXISTS bronze_backfill_task
    WAREHOUSE = GITHUB_WH
    USER_TASK_TIMEOUT_MS = 10800000
    TASK_AUTO_RETRY_ATTEMPTS = 2
AS
DECLARE
    work CURSOR FOR
        SELECT window_start, window_end
        FROM GITHUB_ARCHIVE_DB.PUBLIC.bronze_backfill_queue
        WHERE completed_at IS NULL
          AND window_start >= '2025-01-01 00:00:00 +00:00'::TIMESTAMP_TZ
          AND window_end <= '2026-09-01 00:00:00 +00:00'::TIMESTAMP_TZ
          AND window_end > window_start
        ORDER BY window_start, window_end;
    range_start TIMESTAMP_TZ;
    range_end TIMESTAMP_TZ;
    rows_inserted NUMBER;
BEGIN
    FOR batch IN work DO
        range_start := batch.window_start;
        range_end := batch.window_end;

        BEGIN TRANSACTION;
        MERGE INTO GITHUB_ARCHIVE_DB.BRONZE.bronze_github_events AS bronze
        USING (
            SELECT id, type, created_at_timestamp, repo_id, repo_name,
                   actor_id, actor_login, payload
            FROM SNOWFLAKE_PUBLIC_DATA_FREE.PUBLIC_DATA_FREE.GITHUB_EVENTS
            WHERE type = 'PushEvent'
              AND created_at_timestamp >= :range_start
              AND created_at_timestamp < :range_end
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY id ORDER BY created_at_timestamp DESC
            ) = 1
        ) AS src
        ON bronze.event_id = src.id
        WHEN NOT MATCHED THEN INSERT (
            event_id, event_type, event_timestamp, repo_id, repo_name,
            actor_id, actor_login, payload
        ) VALUES (
            src.id, src.type, src.created_at_timestamp::TIMESTAMP_NTZ,
            src.repo_id, src.repo_name, src.actor_id, src.actor_login,
            PARSE_JSON(src.payload)
        );

        rows_inserted := SQLROWCOUNT;
        UPDATE GITHUB_ARCHIVE_DB.PUBLIC.bronze_backfill_queue
        SET completed_at = CURRENT_TIMESTAMP(), inserted_events = :rows_inserted
        WHERE window_start = :range_start AND window_end = :range_end;
        COMMIT;
    END FOR;
END;
$$;

-- Add the 20 reporting months to the list of work for a fresh setup.
-- Running this again keeps the recorded progress.
MERGE INTO bronze_backfill_queue AS queue
USING (
    WITH month_offsets AS (
        SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1 AS month_offset
        FROM TABLE(GENERATOR(ROWCOUNT => 20))
    )
    SELECT
        DATEADD(month, month_offset, '2025-01-01 00:00:00 +00:00'::TIMESTAMP_TZ) AS window_start,
        DATEADD(month, month_offset + 1, '2025-01-01 00:00:00 +00:00'::TIMESTAMP_TZ) AS window_end
    FROM month_offsets
) AS windows
ON queue.window_start = windows.window_start AND queue.window_end = windows.window_end
WHEN NOT MATCHED THEN INSERT (window_start, window_end)
VALUES (windows.window_start, windows.window_end);
