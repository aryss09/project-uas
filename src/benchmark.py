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
from src.db import db_cursor, fetch_table_rows, reset_tables
from src.integrator import run_integration
from src.parse_dengue import _load_opendengue_cached
from src.scheduler import create_rabbitmq_connection, publish_batches, setup_topology
from src.worker import process_job

logger = logging.getLogger("benchmark")

# Kolom bisnis pada fact_dengue_weather yang dibandingkan antar-skenario (timestamp updated_at diabaikan)
FACT_BUSINESS_COLS = (
    "province_code",
    "province_name",
    "month",
    "dengue_cases",
    "avg_temperature",
    "avg_humidity",
    "total_precipitation",
    "status",
)


def _prepare_queues() -> None:
    conn = create_rabbitmq_connection()
    try:
        ch = conn.channel()
        setup_topology(ch)
        # Tolak menjalankan benchmark jika masih ada worker eksternal agar pembagian beban Skenario B/C akurat
        for queue in (DENGUE_QUEUE, WEATHER_QUEUE):
            if ch.queue_declare(queue=queue, passive=True).method.consumer_count > 0:
                raise RuntimeError(f"Stop external workers listening on {queue} before running benchmark.")
            ch.queue_purge(queue)
    finally:
        conn.close()


def _wait_for_workers_ready(worker_count: int, timeout_s: float = 15.0) -> None:
    # Tunggu hingga seluruh worker tersambung ke broker sebelum timer t0 dimulai
    deadline = time.perf_counter() + timeout_s
    conn = create_rabbitmq_connection()
    try:
        ch = conn.channel()
        setup_topology(ch)
        while time.perf_counter() < deadline:
            d_cnt = ch.queue_declare(queue=DENGUE_QUEUE, passive=True).method.consumer_count
            w_cnt = ch.queue_declare(queue=WEATHER_QUEUE, passive=True).method.consumer_count
            if d_cnt >= worker_count and w_cnt >= worker_count:
                return
            time.sleep(0.05)
    finally:
        conn.close()
    raise TimeoutError(f"Timed out waiting for {worker_count} RabbitMQ worker(s) to subscribe.")


def _wait_for_jobs_done(expected_jobs: int, timeout_s: float = 120.0) -> None:
    deadline = time.perf_counter() + timeout_s
    while time.perf_counter() < deadline:
        with db_cursor() as cur:
            cur.execute("SELECT status, COUNT(*) FROM job_log GROUP BY status")
            counts = dict(cur.fetchall())
        if counts.get("failed", 0) > 0:
            raise RuntimeError(f"Benchmark aborted: {counts['failed']} job(s) failed in job_log.")
        if counts.get("success", 0) >= expected_jobs:
            conn = create_rabbitmq_connection()
            try:
                ch = conn.channel()
                empty = all(ch.queue_declare(queue=q, passive=True).method.message_count == 0 for q in (DENGUE_QUEUE, WEATHER_QUEUE))
            finally:
                conn.close()
            if empty:
                time.sleep(0.05)  # jeda singkat agar basic_ack selesai terkirim sebelum worker dihentikan
                return
        time.sleep(0.05)
    raise TimeoutError(f"Timed out waiting for {expected_jobs} completed jobs.")


def _fetch_fact_snapshot() -> tuple[list[tuple[Any, ...]], int]:
    rows = fetch_table_rows("fact_dengue_weather", order_by="province_code, month")
    snapshot = [tuple(r[col] for col in FACT_BUSINESS_COLS) for r in rows]
    total_cases = sum(int(r["dengue_cases"] or 0) for r in rows)
    return snapshot, total_cases


def _run_scenario_a(batches: list[dict[str, Any]]) -> float:
    reset_tables()
    _load_opendengue_cached.cache_clear()  # samakan kondisi cold-cache seperti worker subprocess baru
    t0 = time.perf_counter()
    for batch in batches:
        process_job(batch["dengue_job"])
        process_job(batch["weather_job"])
    run_integration(export_csv=False)
    return time.perf_counter() - t0


def _run_scenario_rabbitmq(batches: list[dict[str, Any]], worker_count: int) -> float:
    reset_tables()
    _prepare_queues()
    procs = [subprocess.Popen([sys.executable, "-m", "src.worker", "--quiet"], cwd=str(BASE_DIR)) for _ in range(worker_count)]
    try:
        _wait_for_workers_ready(worker_count)
        t0 = time.perf_counter()
        publish_batches(batches)
        _wait_for_jobs_done(len(batches) * 2)
        # export_csv=False di semua skenario agar waktu penulisan file tidak memihak skenario tertentu
        run_integration(export_csv=False)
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
    baseline_snapshot: list[tuple[Any, ...]] | None = None

    for scenario_id, scenario_name, worker_count in (
        ("A", "direct_processing_one_process", 0),
        ("B", "rabbitmq_one_worker", 1),
        ("C", "rabbitmq_two_workers", 2),
    ):
        for run_idx in range(1, runs + 1):
            duration = _run_scenario_a(batches) if scenario_id == "A" else _run_scenario_rabbitmq(batches, worker_count)
            snapshot, total_cases = _fetch_fact_snapshot()
            baseline_snapshot = snapshot if baseline_snapshot is None else baseline_snapshot
            consistent = (snapshot == baseline_snapshot) and (len(snapshot) == expected_batches)
            records.append({
                "scenario": scenario_id, "scenario_name": scenario_name, "workers": worker_count, "run": run_idx,
                "duration_seconds": round(duration, 4), "batch_count": expected_batches, "job_count": expected_jobs,
                "fact_rows": len(snapshot), "total_dengue_cases": total_cases, "consistency_ok": consistent,
                "cpu_count": cpu_count, "cpu_info": cpu_model, "ram_gb": ram_gb,
            })
            logger.info("Scenario %s (%s) run %d/%d: %.3fs | fact_rows=%d | consistent=%s",
                        scenario_id, scenario_name, run_idx, runs, duration, len(snapshot), consistent)

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(records)
    df.to_csv(BENCHMARK_CSV_PATH, index=False)
    return df


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [BENCHMARK] %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)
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
