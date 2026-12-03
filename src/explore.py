from datetime import datetime, timezone
from pathlib import Path

import duckdb

hour = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H")
jsonl_file = (
    Path(__file__).resolve().parents[1]
    / "data"
    / "raw"
    / "wiki_changes_2026-12-03_15.jsonl"
)

duckdb.sql(f"""
    SELECT COUNT(*) AS record_count
    FROM read_json_auto('{jsonl_file.as_posix()}')
""").show()

duckdb.sql(f"""
    SELECT AVG(count) AS events_per_second
    FROM (
        SELECT date_trunc('second', _observed_at) AS sec, COUNT(*) AS count
        FROM read_json_auto('{jsonl_file.as_posix()}')
        GROUP BY 1
        )
    """).show()

duckdb.sql(f"""
    SELECT wiki, COUNT(*) as volume
    FROM read_json_auto('{jsonl_file.as_posix()}')
    GROUP BY wiki
    ORDER BY volume DESC
    LIMIT 10
""").show()

duckdb.sql(f"""
    SELECT
     type,
     COUNT(*) as event_count,
     ROUND(COUNT(*) * 100.00 / SUM(COUNT(*)) OVER (), 2) as percentage_of_total,
     ROUND(SUM(CASE WHEN bot THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS bot_percentage

    FROM read_json_auto('{jsonl_file.as_posix()}')
    GROUP BY type
    ORDER BY event_count DESC
""").show()

duckdb.sql(f"""
    SELECT
     AVG(epoch(_observed_at - _observed_at)) as avg_lag,
     quantile_cont(epoch(_observed_at - meta.dt), 0.95) AS p95_lag_seconds,

    FROM read_json_auto('{jsonl_file.as_posix()}')

""").show()

duckdb.sql(f"""
    SELECT
     AVG(GREATEST(epoch(_observed_at - meta.dt), 0)) AS avg_lag_s,
     quantile_cont(epoch(_observed_at - meta.dt), 0.95) AS p95_lag_s
    FROM read_json_auto('{jsonl_file.as_posix()}');
""").show()
