"""Versatile RabbitMQ worker serving both q.dengue and q.weather queues."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
from pathlib import Path
from typing import Any

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.config import DENGUE_QUEUE, WEATHER_QUEUE
from src.db import init_schema, log_job, upsert_rows
from src.parse_dengue import extract_dengue_record
from src.parse_weather import parse_weather_json
from src.scheduler import create_rabbitmq_connection, setup_topology

logger = logging.getLogger("worker")


def process_job(payload: dict[str, Any]) -> dict[str, Any]:
    """Execute a single dengue or weather ETL job and persist to MySQL staging + job_log."""
    job_id = str(payload.get("job_id") or "unknown")
    batch_id = str(payload.get("batch_id") or "unknown")
    task = str(payload.get("task") or "unknown")
    try:
        province_code = payload["province_code"]
        province_name = payload["province_name"]
        month = payload["month"]
        if task == "extract_dengue":
            record = extract_dengue_record(province_code, month, batch_id=batch_id, csv_path=payload["input_path"])
            upsert_rows("stg_dengue", [record], key_cols=("province_code", "month"))
        elif task == "extract_weather":
            record = parse_weather_json(payload["input_path"], province_code, province_name, month, batch_id=batch_id)
            upsert_rows("stg_weather", [record], key_cols=("province_code", "month"))
        else:
            raise ValueError(f"Unknown task type: {task}")
        log_job(job_id, batch_id, task, "success")
        return record
    except Exception as exc:
        try:
            log_job(job_id, batch_id, task, "failed", str(exc))
        except Exception:
            logger.exception("Failed to write error state to job_log for %s", job_id)
        raise


def run_worker(max_jobs: int | None = None, prefetch_count: int = 1, quiet: bool = False) -> int:
    """Start consuming from q.dengue and q.weather, sending ACK only after DB write."""
    init_schema()
    conn = create_rabbitmq_connection()
    ch = conn.channel()
    setup_topology(ch)
    # prefetch_count=1 memastikan 1 worker hanya memegang 1 pesan aktif sehingga beban terbagi adil antar worker
    ch.basic_qos(prefetch_count=prefetch_count)
    processed = 0

    def _request_stop(*_args: Any) -> None:
        # Hentikan consumer secara aman saat menerima Ctrl+C / SIGTERM tanpa memotong transaksi DB yang sedang berjalan
        if conn.is_open:
            conn.add_callback_threadsafe(ch.stop_consuming)

    signal.signal(signal.SIGTERM, _request_stop)
    signal.signal(signal.SIGINT, _request_stop)

    def _on_message(channel: Any, method: Any, _props: Any, body: bytes) -> None:
        nonlocal processed
        job_id = "unknown"
        try:
            # Decode JSON di dalam try agar pesan rusak di-NACK dan tidak mematikan worker
            payload = json.loads(body.decode("utf-8"))
            if not isinstance(payload, dict):
                raise ValueError("Job payload must be a JSON object")
            job_id = str(payload.get("job_id") or "unknown")
            process_job(payload)
            # Kirim ACK hanya setelah penulisan ke MySQL (staging + job_log) berhasil
            channel.basic_ack(delivery_tag=method.delivery_tag)
            processed += 1
            if not quiet:
                logger.info("ACK %s (queue=%s, total=%d)", job_id, method.routing_key, processed)
            if max_jobs is not None and processed >= max_jobs:
                channel.stop_consuming()
        except Exception as exc:
            logger.exception("FAILED %s: %s", job_id, exc)
            # requeue=False agar pesan rusak tidak menyebabkan loop kegagalan berulang
            channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    # Satu worker yang sama menyimak kedua antrean (q.dengue dan q.weather)
    for queue in (DENGUE_QUEUE, WEATHER_QUEUE):
        ch.basic_consume(queue=queue, on_message_callback=_on_message)

    if not quiet:
        logger.info("Listening on %s and %s (prefetch=%d)...", DENGUE_QUEUE, WEATHER_QUEUE, prefetch_count)
    try:
        ch.start_consuming()
    except KeyboardInterrupt:
        if not quiet:
            logger.info("Worker interrupted.")
    finally:
        if conn.is_open:
            conn.close()
    return processed


def main() -> None:
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [WORKER pid={os.getpid()}] %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description="ETL RabbitMQ Worker for Dengue & Weather")
    parser.add_argument("--max-jobs", type=int, default=None, help="Stop cleanly after processing N jobs.")
    parser.add_argument("--prefetch", type=int, default=1, help="RabbitMQ QoS prefetch count (default: 1).")
    parser.add_argument("--quiet", action="store_true", help="Reduce per-job info logs (for benchmarks).")
    args = parser.parse_args()
    if args.quiet:
        logger.setLevel(logging.WARNING)
    run_worker(max_jobs=args.max_jobs, prefetch_count=args.prefetch, quiet=args.quiet)


if __name__ == "__main__":
    main()
