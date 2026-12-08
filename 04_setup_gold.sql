USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GITHUB_WH;
USE DATABASE GITHUB_ARCHIVE_DB;
USE SCHEMA GOLD;

-- Store each repository name and when we first and last saw activity.
CREATE TABLE IF NOT EXISTS dim_repositories (
    repo_id NUMBER NOT NULL,
    repo_name STRING NOT NULL,
    repo_org STRING,
    first_seen_at TIMESTAMP_NTZ,
    last_seen_at TIMESTAMP_NTZ,
    CONSTRAINT pk_dim_repo PRIMARY KEY (repo_id)
);

-- Store each account name and when we first and last saw activity.
CREATE TABLE IF NOT EXISTS dim_actors (
    actor_id NUMBER NOT NULL,
    actor_login STRING NOT NULL,
    first_seen_at TIMESTAMP_NTZ,
    last_seen_at TIMESTAMP_NTZ,
    CONSTRAINT pk_dim_actor PRIMARY KEY (actor_id)
);

-- One row per month, repository, and pushing account.
-- Count pushes even when the repository or account is unknown.
CREATE TABLE IF NOT EXISTS fact_repo_actor_monthly_pushes (
    month_start DATE NOT NULL,
    repo_id NUMBER,
    actor_id NUMBER,
    push_count NUMBER NOT NULL
);
