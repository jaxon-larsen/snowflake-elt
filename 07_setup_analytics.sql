USE ROLE ACCOUNTADMIN;
USE WAREHOUSE GITHUB_WH;
USE DATABASE GITHUB_ARCHIVE_DB;
USE SCHEMA GOLD;

-- =====================================================================
-- 1. Repository Velocity & Engagement View
-- =====================================================================
CREATE OR REPLACE VIEW v_repo_velocity_metrics AS
SELECT 
    r.repo_id,
    r.repo_name,
    r.repo_org,
    f.event_date,
    f.total_events,
    f.push_events,
    f.commit_count,
    f.pr_opened_events,
    f.pr_closed_events,
    f.star_events,
    f.fork_events,
    f.distinct_actors,
    -- Activity Density: average events per active contributor
    ROUND(f.total_events / NULLIF(f.distinct_actors, 0), 2) AS events_per_actor,
    -- Weighted Velocity Index: prioritizes code delivery and review
    (f.push_events * 1.0) + (f.commit_count * 0.5) + (f.pr_opened_events * 2.0) + (f.pr_closed_events * 1.5) + (f.star_events * 0.2) AS velocity_score
FROM GITHUB_ARCHIVE_DB.GOLD.fact_repo_velocity_daily f
JOIN GITHUB_ARCHIVE_DB.GOLD.dim_repositories r 
  ON f.repo_id = r.repo_id;

-- =====================================================================
-- 2. Weekly Aggregated Velocity Trends View
-- =====================================================================
CREATE OR REPLACE VIEW v_weekly_platform_trends AS
SELECT 
    DATE_TRUNC('WEEK', event_date) AS velocity_week,
    COUNT(DISTINCT repo_id) AS active_repos,
    SUM(total_events) AS total_weekly_events,
    SUM(push_events) AS total_push_events,
    SUM(commit_count) AS total_commits,
    SUM(pr_opened_events) AS total_prs_opened,
    SUM(pr_closed_events) AS total_prs_closed,
    SUM(star_events) AS total_stars,
    SUM(fork_events) AS total_forks
FROM GITHUB_ARCHIVE_DB.GOLD.fact_repo_velocity_daily
GROUP BY DATE_TRUNC('WEEK', event_date);
