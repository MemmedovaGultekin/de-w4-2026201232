# Architectural & Engineering Decisions (`2026201232`)

- **DuckDB over pandas for SQL & Parquet:** Used DuckDB for Parquet writing and `GROUP BY ... FILTER (WHERE pm25 > 35)` aggregations with minimal overhead and deterministic SQL types.
- **Temporary JSON + `read_json_auto`:** DuckDB replacement scans reject raw Python `list` objects in `con.register()`, so `transform_day` writes parsed records to a temporary JSON file for `read_json_auto` and removes it in `finally`.
- **Idempotent Upsert (`PRIMARY KEY (sensor, day)`):** Re-running any date (`--date` or Airflow `ds`) updates existing rows in place instead of duplicating daily sensor aggregates.
- **Partitioned Silver Layout:** Stored Parquet files under `data/silver/day=<YYYY-MM-DD>/readings.parquet` so daily backfills stay isolated by partition.