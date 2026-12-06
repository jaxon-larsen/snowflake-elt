USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GITHUB_WH;
USE DATABASE GITHUB_ARCHIVE_DB;
USE SCHEMA GOLD;

-- Represents a single repository and when activity was observed
CREATE TABLE IF NOT EXISTS dim_repositories (
    repo_id NUMBER NOT NULL,
    repo_name STRING NOT NULL,
    repo_org STRING,
    first_seen_at TIMESTAMP_NTZ,
    last_seen_at TIMESTAMP_NTZ,
    CONSTRAINT pk_dim_repo PRIMARY KEY (repo_id)
);

-- Represents aan actor and when they were observed
CREATE TABLE IF NOT EXISTS dim_actors (
    actor_id NUMBER NOT NULL,
    actor_login STRING NOT NULL,
    first_seen_at TIMESTAMP_NTZ,
    last_seen_at TIMESTAMP_NTZ,
    CONSTRAINT pk_dim_actor PRIMARY KEY (actor_id)
);

-- Represents one repo's activity for one day
CREATE TABLE IF NOT EXISTS fact_repo_velocity_daily (
    fact_key STRING NOT NULL,
    repo_id NUMBER NOT NULL,
    event_date DATE NOT NULL,
    total_events NUMBER DEFAULT 0,
    push_events NUMBER DEFAULT 0,
    commit_count NUMBER DEFAULT 0,
    pr_opened_events NUMBER DEFAULT 0,
    pr_closed_events NUMBER DEFAULT 0,
    star_events NUMBER DEFAULT 0,
    fork_events NUMBER DEFAULT 0,
    distinct_actors NUMBER DEFAULT 0,
    updated_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_fact_velocity PRIMARY KEY (fact_key)
);

-- One row per month, repository, and pushing account.
-- Keep missing IDs so their pushes still contribute to the platform total.
CREATE TABLE IF NOT EXISTS fact_repo_actor_monthly_pushes (
    month_start DATE NOT NULL,
    repo_id NUMBER,
    actor_id NUMBER,
    push_count NUMBER NOT NULL
);
