USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GITHUB_WH;
USE DATABASE GITHUB_ARCHIVE_DB;
USE SCHEMA GOLD;

CREATE TABLE IF NOT EXISTS dim_repositories (
    repo_id NUMBER NOT NULL,
    repo_name STRING NOT NULL,
    repo_org STRING,
    first_seen_at TIMESTAMP_NTZ,
    last_seen_at TIMESTAMP_NTZ,
    CONSTRAINT pk_dim_repo PRIMARY KEY (repo_id)
);

CREATE TABLE IF NOT EXISTS dim_actors (
    actor_id NUMBER NOT NULL,
    actor_login STRING NOT NULL,
    first_seen_at TIMESTAMP_NTZ,
    last_seen_at TIMESTAMP_NTZ,
    CONSTRAINT pk_dim_actor PRIMARY KEY (actor_id)
);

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