"""Benchmark runner comparing Scenario A (direct), B (1 worker), and C (2 workers)."""

from __future__ import annotations

import argparse
import logging
import os
import platform
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd
import psutil

from src.config import BASE_DIR, BENCHMARK_CSV_PATH, DENGUE_QUEUE, RESULTS_DIR, WEATHER_QUEUE, build_batches
from src.db import count_rows, fetch_table_rows, reset_tables
from src.integrator import run_integration
from src.scheduler import create_rabbitmq_connection, publish_batches, setup_topology
from src.worker import process_job

logging.basicConfig(level=logging.INFO, format="%(asctime)s [BENCHMARK] %(levelname)s %(message)s")
logger = logging.getLogger("benchmark")


def _purge_queues() -> None:
    conn = create_rabbitmq_connection()
    try:
        ch = conn.channel()
        setup_topology(ch)
        ch.queue_purge(DENGUE_QUEUE)
        ch.queue_purge(WEATHER_QUEUE)
    finally:
        conn.close()


def _wait_for_staging(expected_batches: int, timeout_s: float = 120.0) -> None:
    deadline = time.perf_counter() + timeout_s
    while time.perf_counter() < deadline:
        if count_rows("stg_dengue") >= expected_batches and count_rows("stg_weather") >= expected_batches:
            return
        time.sleep(0.05)
    raise TimeoutError(f"Timed out waiting for {expected_batches} staging rows.")


def _compute_fact_checksum() -> tuple[int, int, float, float]:
    rows = fetch_table_rows("fact_dengue_weather", order_by="province_code, month")
    return (
        len(rows),
        sum(int(r["dengue_cases"] or 0) for r in rows),
        round(sum(float(r["avg_temperature"] or 0.0) for r in rows), 2),
        round(sum(float(r["total_precipitation"] or 0.0) for r in rows), 2),
    )


def _run_scenario_a(batches: list[dict[str, Any]]) -> float:
    reset_tables()
    t0 = time.perf_counter()
    for batch in batches:
        process_job(batch["dengue_job"])
        process_job(batch["weather_job"])
    run_integration(export_csv=False)
    return time.perf_counter() - t0


def _run_scenario_rabbitmq(batches: list[dict[str, Any]], worker_count: int) -> float:
    reset_tables()
    _purge_queues()
    procs = [subprocess.Popen([sys.executable, "-m", "src.worker", "--quiet"], cwd=str(BASE_DIR)) for _ in range(worker_count)]
    time.sleep(1.5)  # ponytail: fixed warmup sleep; switch to readiness event if worker startup exceeds 1.5s
    try:
        t0 = time.perf_counter()
        publish_batches(batches)
        _wait_for_staging(len(batches))
        run_integration(export_csv=(worker_count == 2))
        return time.perf_counter() - t0
    finally:
        for p in procs:
            p.terminate()
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()


def run_benchmark(runs: int = 3) -> pd.DataFrame:
    """Execute Scenarios A, B, and C for `runs` repetitions and save results/benchmark.csv."""
    batches = build_batches()
    expected_batches, expected_jobs = len(batches), len(batches) * 2
    cpu_model = platform.processor() or platform.machine()
    cpu_count = os.cpu_count() or 1
    ram_gb = round(psutil.virtual_memory().total / (1024**3), 2)

    records: list[dict[str, Any]] = []
    baseline_checksum: tuple[int, int, float, float] | None = None

    for scenario_id, scenario_name, worker_count in (
        ("A", "direct_processing_one_process", 0),
        ("B", "rabbitmq_one_worker", 1),
        ("C", "rabbitmq_two_workers", 2),
    ):
        for run_idx in range(1, runs + 1):
            duration = _run_scenario_a(batches) if scenario_id == "A" else _run_scenario_rabbitmq(batches, worker_count)
            checksum = _compute_fact_checksum()
            baseline_checksum = baseline_checksum or checksum
            consistent = (checksum == baseline_checksum) and (checksum[0] == expected_batches)
            records.append({
                "scenario": scenario_id, "scenario_name": scenario_name, "workers": worker_count, "run": run_idx,
                "duration_seconds": round(duration, 4), "batch_count": expected_batches, "job_count": expected_jobs,
                "fact_rows": checksum[0], "total_dengue_cases": checksum[1], "consistency_ok": consistent,
                "cpu_count": cpu_count, "cpu_info": cpu_model, "ram_gb": ram_gb,
            })
            logger.info("Scenario %s (%s) run %d/%d: %.3fs | fact_rows=%d | consistent=%s",
                        scenario_id, scenario_name, run_idx, runs, duration, checksum[0], consistent)

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(records)
    df.to_csv(BENCHMARK_CSV_PATH, index=False)
    return df


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark Scenarios A, B, and C")
    parser.add_argument("--runs", type=int, default=3, help="Runs per scenario (default: 3).")
    df = run_benchmark(runs=parser.parse_args().runs)
    summary = df.groupby(["scenario", "scenario_name"], as_index=False).agg(
        median_s=("duration_seconds", "median"), min_s=("duration_seconds", "min"),
        max_s=("duration_seconds", "max"), all_consistent=("consistency_ok", "all"),
    )
    print("\n=== Benchmark Summary ===")
    print(summary.to_string(index=False))


if __name__ == "__main__":
    main()
