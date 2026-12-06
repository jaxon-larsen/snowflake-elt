USE ROLE ACCOUNTADMIN;
GRANT EXECUTE TASK ON ACCOUNT TO ROLE ACCOUNTADMIN;

USE WAREHOUSE GITHUB_WH;
USE DATABASE GITHUB_ARCHIVE_DB;
USE SCHEMA PUBLIC;

-- Suspend existing tasks before modifying DAG
ALTER TASK IF EXISTS GITHUB_ARCHIVE_DB.PUBLIC.bronze_to_silver_task SUSPEND;
ALTER TASK IF EXISTS GITHUB_ARCHIVE_DB.PUBLIC.silver_to_gold_task SUSPEND;

-- Bronze -> Silver
CREATE OR REPLACE TASK GITHUB_ARCHIVE_DB.PUBLIC.bronze_to_silver_task
    WAREHOUSE = GITHUB_WH
    SCHEDULE = '5 MINUTE' -- Check once every five minutes
    WHEN SYSTEM$STREAM_HAS_DATA('GITHUB_ARCHIVE_DB.BRONZE.bronze_events_stream') -- Only merge when something has changed
AS MERGE INTO GITHUB_ARCHIVE_DB.SILVER.silver_github_events AS tgt
USING (
    SELECT
        event_id,
        event_type,
        event_timestamp,
        repo_id,
        repo_name,
        SPLIT_PART(repo_name, '/', 1) AS repo_org,
        actor_id,
        COALESCE(
            actor_login,
            payload:actor.login::STRING,
            payload:sender.login::STRING
        ) AS actor_login,
        payload:action::STRING AS action,
        ARRAY_SIZE(payload:commits) AS commit_count,
        source_batch_id,
        ingested_at
    FROM GITHUB_ARCHIVE_DB.BRONZE.bronze_events_stream
    -- Pick one copy per event in this batch.
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY event_id
        ORDER BY event_timestamp DESC, ingested_at DESC NULLS LAST
    ) = 1
) AS src
ON tgt.event_id = src.event_id
-- Once an event is in Silver, later copies leave it unchanged.
WHEN NOT MATCHED THEN
    INSERT (
        event_id, event_type, event_timestamp, repo_id, repo_name,
        repo_org, actor_id, actor_login, action, commit_count,
        source_batch_id, ingested_at
    )
    VALUES (
        src.event_id, src.event_type, src.event_timestamp, src.repo_id, src.repo_name,
        src.repo_org, src.actor_id, src.actor_login, src.action, src.commit_count,
        src.source_batch_id, src.ingested_at
    );

-- Silver -> Gold
CREATE OR REPLACE TASK GITHUB_ARCHIVE_DB.PUBLIC.silver_to_gold_task
    WAREHOUSE = GITHUB_WH
    AFTER GITHUB_ARCHIVE_DB.PUBLIC.bronze_to_silver_task
    WHEN SYSTEM$STREAM_HAS_DATA('GITHUB_ARCHIVE_DB.SILVER.silver_events_stream')
AS:
BEGIN
    BEGIN TRANSACTION;

    -- 1. Upsert Repository Dimension
    MERGE INTO GITHUB_ARCHIVE_DB.GOLD.dim_repositories AS tgt
    USING (
        SELECT 
            repo_id,
            ARRAY_AGG(repo_name) WITHIN GROUP (ORDER BY event_timestamp DESC)[0]::STRING AS repo_name,
            ARRAY_AGG(repo_org) WITHIN GROUP (ORDER BY event_timestamp DESC)[0]::STRING AS repo_org,
            MIN(event_timestamp) AS first_seen_at,
            MAX(event_timestamp) AS last_seen_at
        FROM GITHUB_ARCHIVE_DB.SILVER.silver_events_stream
        WHERE repo_id IS NOT NULL
        GROUP BY repo_id
    ) AS src
    ON tgt.repo_id = src.repo_id
    WHEN MATCHED THEN
        UPDATE SET 
            tgt.repo_name = src.repo_name,
            tgt.repo_org = src.repo_org,
            tgt.last_seen_at = GREATEST(tgt.last_seen_at, src.last_seen_at)
    WHEN NOT MATCHED THEN
        INSERT (repo_id, repo_name, repo_org, first_seen_at, last_seen_at)
        VALUES (src.repo_id, src.repo_name, src.repo_org, src.first_seen_at, src.last_seen_at);

    -- 2. Upsert Actor Dimension
    MERGE INTO GITHUB_ARCHIVE_DB.GOLD.dim_actors AS tgt
    USING (
        SELECT 
            actor_id,
            ARRAY_AGG(actor_login) WITHIN GROUP (ORDER BY event_timestamp DESC)[0]::STRING AS actor_login,
            MIN(event_timestamp) AS first_seen_at,
            MAX(event_timestamp) AS last_seen_at
        FROM GITHUB_ARCHIVE_DB.SILVER.silver_events_stream
        WHERE actor_id IS NOT NULL
        GROUP BY actor_id
    ) AS src
    ON tgt.actor_id = src.actor_id
    WHEN MATCHED THEN
        UPDATE SET 
            tgt.actor_login = COALESCE(src.actor_login, tgt.actor_login),
            tgt.last_seen_at = GREATEST(tgt.last_seen_at, src.last_seen_at)
    WHEN NOT MATCHED AND src.actor_login IS NOT NULL THEN
        INSERT (actor_id, actor_login, first_seen_at, last_seen_at)
        VALUES (src.actor_id, src.actor_login, src.first_seen_at, src.last_seen_at);

    -- 3. Upsert Daily Velocity Fact
    MERGE INTO GITHUB_ARCHIVE_DB.GOLD.fact_repo_velocity_daily AS tgt
    USING (
        WITH touched_keys AS (
            SELECT DISTINCT repo_id, event_timestamp::DATE AS event_date
            FROM GITHUB_ARCHIVE_DB.SILVER.silver_events_stream
            WHERE repo_id IS NOT NULL
        )
        SELECT 
            MD5(CONCAT(s.repo_id::STRING, '_', TO_VARCHAR(s.event_timestamp::DATE, 'YYYY-MM-DD'))) AS fact_key,
            s.repo_id,
            s.event_timestamp::DATE AS event_date,
            COUNT(*) AS total_events,
            COUNT_IF(s.event_type = 'PushEvent') AS push_events,
            COALESCE(SUM(s.commit_count), 0) AS commit_count,
            COUNT_IF(s.event_type = 'PullRequestEvent' AND s.action = 'opened') AS pr_opened_events,
            COUNT_IF(s.event_type = 'PullRequestEvent' AND s.action = 'closed') AS pr_closed_events,
            COUNT_IF(s.event_type = 'WatchEvent') AS star_events,
            COUNT_IF(s.event_type = 'ForkEvent') AS fork_events,
            COUNT(DISTINCT s.actor_id) AS distinct_actors
        FROM GITHUB_ARCHIVE_DB.SILVER.silver_github_events s
        INNER JOIN touched_keys tk
            ON s.repo_id = tk.repo_id 
           AND s.event_timestamp::DATE = tk.event_date
        GROUP BY s.repo_id, s.event_timestamp::DATE
    ) AS src
    ON tgt.fact_key = src.fact_key
    WHEN MATCHED THEN
        UPDATE SET 
            tgt.total_events = src.total_events,
            tgt.push_events = src.push_events,
            tgt.commit_count = src.commit_count,
            tgt.pr_opened_events = src.pr_opened_events,
            tgt.pr_closed_events = src.pr_closed_events,
            tgt.star_events = src.star_events,
            tgt.fork_events = src.fork_events,
            tgt.distinct_actors = src.distinct_actors,
            tgt.updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN
        INSERT (
            fact_key, repo_id, event_date, total_events, push_events,
            commit_count, pr_opened_events, pr_closed_events, star_events,
            fork_events, distinct_actors, updated_at
        )
        VALUES (
            src.fact_key, src.repo_id, src.event_date, src.total_events, src.push_events,
            src.commit_count, src.pr_opened_events, src.pr_closed_events, src.star_events,
            src.fork_events, src.distinct_actors, CURRENT_TIMESTAMP()
        );

    -- Recompute the monthly groups affected by new pushes, including late arrivals.
    MERGE INTO GITHUB_ARCHIVE_DB.GOLD.fact_repo_actor_monthly_pushes AS tgt
    USING (
        WITH touched_groups AS (
            SELECT DISTINCT DATE_TRUNC('month', event_timestamp::DATE) AS month_start, repo_id, actor_id
            FROM GITHUB_ARCHIVE_DB.SILVER.silver_events_stream
            WHERE event_type = 'PushEvent'
        )
        SELECT g.month_start, g.repo_id, g.actor_id, COUNT(*) AS push_count
        FROM GITHUB_ARCHIVE_DB.SILVER.silver_github_events AS s
        JOIN touched_groups AS g
          ON s.event_timestamp >= g.month_start
         AND s.event_timestamp < DATEADD('month', 1, g.month_start)
         AND s.repo_id IS NOT DISTINCT FROM g.repo_id
         AND s.actor_id IS NOT DISTINCT FROM g.actor_id
        WHERE s.event_type = 'PushEvent'
        GROUP BY g.month_start, g.repo_id, g.actor_id
    ) AS src
    ON tgt.month_start = src.month_start
   AND tgt.repo_id IS NOT DISTINCT FROM src.repo_id
   AND tgt.actor_id IS NOT DISTINCT FROM src.actor_id
    WHEN MATCHED THEN UPDATE SET tgt.push_count = src.push_count
    WHEN NOT MATCHED THEN
        INSERT (month_start, repo_id, actor_id, push_count)
        VALUES (src.month_start, src.repo_id, src.actor_id, src.push_count);

    COMMIT;
END;

-- Build the new fact from existing Silver history before resuming the tasks.
INSERT OVERWRITE INTO GITHUB_ARCHIVE_DB.GOLD.fact_repo_actor_monthly_pushes
    (month_start, repo_id, actor_id, push_count)
SELECT DATE_TRUNC('month', event_timestamp::DATE), repo_id, actor_id, COUNT(*)
FROM GITHUB_ARCHIVE_DB.SILVER.silver_github_events
WHERE event_type = 'PushEvent'
GROUP BY DATE_TRUNC('month', event_timestamp::DATE), repo_id, actor_id;

-- Resume tasks in dependency order (child first, then root)
ALTER TASK GITHUB_ARCHIVE_DB.PUBLIC.silver_to_gold_task RESUME;
ALTER TASK GITHUB_ARCHIVE_DB.PUBLIC.bronze_to_silver_task RESUME;
