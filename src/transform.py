from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path
import duckdb
from src.extract import logger, setup_logging


def transform_day(
    day: str,
    bronze_root: str | Path = "data/bronze",
    silver_root: str | Path = "data/silver",
) -> Path:
    bronze_dir = Path(bronze_root) / day
    files = sorted(bronze_dir.glob("page_*.json"))
    records: list[dict] = []
    for f in files:
        doc = json.loads(f.read_text(encoding="utf-8"))
        records.extend(doc.get("items", []))

    silver_dir = Path(silver_root) / f"day={day}"
    silver_dir.mkdir(parents=True, exist_ok=True)
    out_parquet = silver_dir / "readings.parquet"

    con = duckdb.connect()
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as tmp:
        json.dump(records, tmp, ensure_ascii=False)
        tmp_path = Path(tmp.name)

    try:
        if records:
            con.execute(
                f"""
                COPY (
                    SELECT
                        CAST(sensor AS VARCHAR) AS sensor,
                        CAST(city AS VARCHAR) AS city,
                        CAST(ts AS TIMESTAMP) AS ts,
                        CAST(CAST(ts AS TIMESTAMP) AS DATE) AS day,
                        CAST(temp_c AS DOUBLE) AS temp_c,
                        CAST(pm25 AS DOUBLE) AS pm25
                    FROM read_json_auto('{tmp_path.as_posix()}')
                ) TO '{out_parquet.as_posix()}' (FORMAT PARQUET)
                """
            )
        else:
            con.execute(
                f"""
                COPY (
                    SELECT
                        CAST(NULL AS VARCHAR) AS sensor,
                        CAST(NULL AS VARCHAR) AS city,
                        CAST(NULL AS TIMESTAMP) AS ts,
                        CAST(NULL AS DATE) AS day,
                        CAST(NULL AS DOUBLE) AS temp_c,
                        CAST(NULL AS DOUBLE) AS pm25
                    WHERE FALSE
                ) TO '{out_parquet.as_posix()}' (FORMAT PARQUET)
                """
            )
    finally:
        tmp_path.unlink(missing_ok=True)

    gold_rows = con.execute(
        f"""
        SELECT
            sensor,
            day,
            ROUND(AVG(temp_c), 2) AS avg_temp_c,
            MAX(pm25) AS max_pm25,
            COUNT(*) FILTER (WHERE pm25 > 35) AS pm25_gt_35_hours
        FROM read_parquet('{out_parquet.as_posix()}')
        GROUP BY sensor, day
        ORDER BY sensor, day
        """
    ).fetchall()

    logger.info(f"TRANSFORM_DONE | day={day} | silver={out_parquet} | gold_rows={len(gold_rows)}")
    for r in gold_rows:
        logger.info(f"GOLD_PREVIEW | sensor={r[0]} | day={r[1]} | avg_temp={r[2]} | max_pm25={r[3]} | gt35_h={r[4]}")
    return out_parquet


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    args = parser.parse_args()
    setup_logging()
    transform_day(args.date)
# Step 3: Bronze JSON to Silver Parquet and daily Gold metrics
