from __future__ import annotations

import argparse
from pathlib import Path
import duckdb
from src.extract import logger, setup_logging


def load_day(
    day: str,
    silver_root: str | Path = "data/silver",
    db_path: str | Path = "w4_gold.duckdb",
) -> int:
    parquet_path = Path(silver_root) / f"day={day}" / "readings.parquet"
    con = duckdb.connect(str(db_path))

    con.execute(
        """
        CREATE TABLE IF NOT EXISTS gold_sensor_daily (
            sensor VARCHAR NOT NULL,
            day DATE NOT NULL,
            city VARCHAR NOT NULL,
            avg_temp_c DOUBLE NOT NULL,
            max_pm25 DOUBLE NOT NULL,
            pm25_gt_35_hours BIGINT NOT NULL,
            PRIMARY KEY (sensor, day)
        )
        """
    )

    con.execute(
        f"""
        INSERT INTO gold_sensor_daily (sensor, day, city, avg_temp_c, max_pm25, pm25_gt_35_hours)
        SELECT
            sensor,
            day,
            ANY_VALUE(city) AS city,
            ROUND(AVG(temp_c), 2) AS avg_temp_c,
            MAX(pm25) AS max_pm25,
            COUNT(*) FILTER (WHERE pm25 > 35) AS pm25_gt_35_hours
        FROM read_parquet('{parquet_path.as_posix()}')
        WHERE sensor IS NOT NULL
        GROUP BY sensor, day
        ON CONFLICT (sensor, day) DO UPDATE SET
            city = EXCLUDED.city,
            avg_temp_c = EXCLUDED.avg_temp_c,
            max_pm25 = EXCLUDED.max_pm25,
            pm25_gt_35_hours = EXCLUDED.pm25_gt_35_hours
        """
    )

    total_cnt = con.execute("SELECT COUNT(*) FROM gold_sensor_daily").fetchone()[0]
    day_cnt = con.execute(f"SELECT COUNT(*) FROM gold_sensor_daily WHERE day = DATE '{day}'").fetchone()[0]
    logger.info(f"LOAD_IDEMPOTENT_OK | day={day} | day_rows={day_cnt} | total_gold_rows={total_cnt}")
    return total_cnt


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    args = parser.parse_args()
    setup_logging()
    load_day(args.date)
# Step 4: Load aggregated daily metrics into DuckDB gold_sensor_daily

# Step 5: Idempotent upsert via ON CONFLICT (sensor, day) DO UPDATE
