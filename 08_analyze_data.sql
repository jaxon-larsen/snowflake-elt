-- Gold stores push totals by month, repository, and account, plus their names.

-- Report only complete months through August 2026. Event months are UTC.
SET report_end_exclusive = DATE '2026-09-01';

-- 1. Monthly observed public push activity.
SELECT
    month_start,
    SUM(push_count) AS total_pushes,
    COUNT(DISTINCT actor_id) AS total_actors_pushing,
    COUNT(DISTINCT repo_id) AS total_repos_being_pushed_to,
    SUM(IFF(actor_id IS NOT NULL, push_count, 0))
        / NULLIFZERO(COUNT(DISTINCT actor_id)) AS pushes_per_active_account
FROM GITHUB_ARCHIVE_DB.GOLD.FACT_REPO_ACTOR_MONTHLY_PUSHES
WHERE month_start < $report_end_exclusive
GROUP BY month_start
ORDER BY month_start;

-- 2. See which repositories had the most pushes in the selected month.
SELECT
    dr.repo_name AS repo_name,
    SUM(fp.push_count) AS total_repo_pushes,
    COUNT(DISTINCT fp.actor_id) AS num_distinct_accounts
FROM GITHUB_ARCHIVE_DB.GOLD.FACT_REPO_ACTOR_MONTHLY_PUSHES fp
LEFT JOIN GITHUB_ARCHIVE_DB.GOLD.DIM_REPOSITORIES dr
    ON fp.repo_id = dr.repo_id
WHERE fp.repo_id IS NOT NULL
    AND fp.month_start = DATE '2025-01-01'
    AND fp.month_start < $report_end_exclusive
GROUP BY fp.repo_id, dr.repo_name
ORDER BY total_repo_pushes DESC;

-- 3. Biggest repository changes, January to February 2025. Requires two complete months.
SELECT
    fp.repo_id, dr.repo_name,
    SUM(IFF(fp.month_start = DATE '2025-01-01', fp.push_count, 0)) AS jan_pushes,
    SUM(IFF(fp.month_start = DATE '2025-02-01', fp.push_count, 0)) AS feb_pushes,
    feb_pushes - jan_pushes AS change
FROM GITHUB_ARCHIVE_DB.GOLD.FACT_REPO_ACTOR_MONTHLY_PUSHES fp
LEFT JOIN GITHUB_ARCHIVE_DB.GOLD.DIM_REPOSITORIES dr ON fp.repo_id = dr.repo_id
WHERE fp.month_start IN (DATE '2025-01-01', DATE '2025-02-01')
    AND fp.repo_id IS NOT NULL
    AND fp.month_start < $report_end_exclusive
GROUP BY fp.repo_id, dr.repo_name
ORDER BY ABS(change) DESC, fp.repo_id;

-- 4. Top 10 accounts by pushes or distinct repositories reached.
WITH account_totals AS (
    SELECT actor_id, SUM(push_count) AS pushes, COUNT(DISTINCT repo_id) AS repos
    FROM GITHUB_ARCHIVE_DB.GOLD.FACT_REPO_ACTOR_MONTHLY_PUSHES
    WHERE month_start = DATE '2025-01-01' AND actor_id IS NOT NULL
      AND month_start < $report_end_exclusive
    GROUP BY actor_id
)
SELECT a.actor_id, d.actor_login, a.pushes, a.repos,
    ROW_NUMBER() OVER (ORDER BY a.pushes DESC, a.actor_id) AS push_rank,
    RANK() OVER (ORDER BY a.repos DESC) AS reach_rank
FROM account_totals a
LEFT JOIN GITHUB_ARCHIVE_DB.GOLD.DIM_ACTORS d ON a.actor_id = d.actor_id
QUALIFY push_rank <= 10 OR reach_rank <= 10
ORDER BY push_rank;
