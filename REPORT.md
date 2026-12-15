# Week 4 ETL & Orchestration Report (`2026201232`)

- **Student / ID:** `2026201232`
- **City & Sensors:** Lənkəran (`S48-1`, `S48-2`, `S48-3` — 3 sensors, 24 hourly readings per sensor per day = 72 readings/day)
- **Pipeline Architecture:** Bronze (`data/bronze/<day>/page_*.json`) -> Silver (`data/silver/day=<day>/readings.parquet`) -> Gold (`w4_gold.duckdb`, table `gold_sensor_daily`)

## Execution Summary

1. **API Exploration (`01_api_explore.png`):** Verified `/v1/readings` endpoint behavior, intermittent `503 Service Unavailable` / `429` responses, and `200 OK` JSON payloads for `2026-11-01`.
2. **Extract with Retry (`02_extract_retry.png`):** `src/extract.py` paginates `per_page=20`, saves raw JSON pages under `data/bronze/<date>/`, and applies exponential backoff with jitter and `Retry-After` support.
3. **Transform to Silver & Gold Preview (`03_transform_silver_gold.png`):** `src/transform.py` reads Bronze JSON files via DuckDB `read_json_auto`, casts types (`TIMESTAMP`, `DATE`, `DOUBLE`, `VARCHAR`), writes Parquet to `data/silver/day=<date>/readings.parquet`, and computes daily metrics (`avg_temp_c`, `max_pm25`, `pm25_gt_35_hours`).
4. **Idempotent Load (`04_idempotent_load.png`):** `src/load.py` upserts into `gold_sensor_daily` keyed by `(sensor, day)` using `ON CONFLICT (sensor, day) DO UPDATE`. Running `2026-11-01` twice kept `day_rows=3` and `total_gold_rows=3`.
5. **Backfill (`05_backfill_dag.png`):** Processed `2026-11-02` through `2026-11-07`, including automatic retry on `2026-11-07` page 4 (`503` -> `200`), reaching `21` total Gold rows across 7 days.