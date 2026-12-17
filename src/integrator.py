"""Integrator joining stg_dengue and stg_weather into fact_dengue_weather."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path
from typing import Any

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd

from src.config import DATA_PROCESSED_DIR
from src.db import db_cursor, fetch_table_rows, init_schema, log_job, upsert_rows

logger = logging.getLogger("integrator")


def run_integration(export_csv: bool = False) -> dict[str, Any]:
    """Join staging tables by (province_code, month), upsert fact table, and report partials."""
    init_schema()
    dengue_rows = fetch_table_rows("stg_dengue", order_by="province_code, month")
    weather_rows = fetch_table_rows("stg_weather", order_by="province_code, month")

    # Petakan kedua tabel staging berdasarkan pasangan kunci (province_code, month)
    dengue_map = {(r["province_code"], r["month"]): r for r in dengue_rows}
    weather_map = {(r["province_code"], r["month"]): r for r in weather_rows}

    fact_rows: list[dict[str, Any]] = []
    partial_batches: list[dict[str, str]] = []

    for key in sorted(set(dengue_map) | set(weather_map)):
        province_code, month = key
        d_row, w_row = dengue_map.get(key), weather_map.get(key)
        if d_row is not None and w_row is not None:
            status = "complete" if d_row["dengue_cases"] is not None and w_row["weather_quality_status"] == "complete" else "incomplete_data"
            fact_rows.append({
                "province_code": province_code,
                "province_name": d_row["province_name"],
                "month": month,
                "dengue_cases": d_row["dengue_cases"],
                "avg_temperature": w_row["avg_temperature"],
                "avg_humidity": w_row["avg_humidity"],
                "total_precipitation": w_row["total_precipitation"],
                "status": status,
            })
        else:
            # Jika baru satu sumber yang masuk, jangan paksa masuk ke fact; catat sebagai batch parsial di job_log
            missing_side = "weather" if w_row is None else "dengue"
            batch_id = (d_row or w_row)["batch_id"] or f"batch-{month}-{province_code}"
            partial_batches.append({"batch_id": batch_id, "province_code": province_code, "month": month, "status": f"partial_missing_{missing_side}"})
            log_job(f"integrate-{month}-{province_code}", batch_id, "integrate_batch", "partial", f"Waiting for {missing_side} staging record")

    written = upsert_rows("fact_dengue_weather", fact_rows, key_cols=("province_code", "month"))

    # Perbarui status partial di job_log bila pasangan staging kini sudah lengkap
    completed_ids = {f"integrate-{r['month']}-{r['province_code']}" for r in fact_rows}
    if completed_ids:
        with db_cursor() as cur:
            cur.execute("SELECT job_id FROM job_log WHERE task = 'integrate_batch' AND status = 'partial'")
            resolved = [(jid,) for (jid,) in cur.fetchall() if jid in completed_ids]
            if resolved:
                cur.executemany(
                    "UPDATE job_log SET status = 'success', error_message = NULL WHERE job_id = %s",
                    resolved,
                )

    if export_csv:
        DATA_PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
        for name, rows in (
            ("dengue_monthly.csv", dengue_rows),
            ("weather_monthly.csv", weather_rows),
            ("dengue_weather_joined.csv", fetch_table_rows("fact_dengue_weather", order_by="province_code, month")),
        ):
            pd.DataFrame(rows).to_csv(DATA_PROCESSED_DIR / name, index=False)

    return {
        "stg_dengue_count": len(dengue_rows),
        "stg_weather_count": len(weather_rows),
        "fact_upserted": written,
        "partial_count": len(partial_batches),
        "partial_batches": partial_batches,
    }


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [INTEGRATOR] %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Integrate staging tables into fact_dengue_weather.")
    parser.add_argument("--export-csv", action="store_true", help="Export processed CSVs to data/processed/.")
    summary = run_integration(export_csv=parser.parse_args().export_csv)
    logger.info(
        "Integration done: stg_dengue=%d, stg_weather=%d, fact_upserted=%d, partial=%d",
        summary["stg_dengue_count"], summary["stg_weather_count"], summary["fact_upserted"], summary["partial_count"],
    )
    for item in summary["partial_batches"]:
        logger.warning("Partial batch: %s (%s)", item["batch_id"], item["status"])


if __name__ == "__main__":
    main()
