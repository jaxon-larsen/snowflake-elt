# GitHub Archive ELT on Snowflake

This project loads public GitHub `PushEvent` records from `SNOWFLAKE_PUBLIC_DATA_FREE.PUBLIC_DATA_FREE.GITHUB_EVENTS` into Bronze, deduplicates them in Silver, and aggregates them by month, repository, and actor in Gold, reflecting public data on GH Archive.
The reporting window starts January 1, 2025 and ends at September 1, 2026.
