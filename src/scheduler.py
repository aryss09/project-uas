"""RabbitMQ producer and APScheduler job publisher for ETL Dengue & Cuaca."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path
from typing import Any

if not __package__:  # allow `python src/scheduler.py` as well as `python -m src.scheduler`
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pika
from apscheduler.schedulers.blocking import BlockingScheduler

from src.config import (
    DEMO_MONTH,
    DEMO_PROVINCE_CODE,
    DENGUE_QUEUE,
    DENGUE_ROUTING_KEY,
    EXCHANGE_NAME,
    EXCHANGE_TYPE,
    RABBITMQ_HOST,
    RABBITMQ_PASS,
    RABBITMQ_PORT,
    RABBITMQ_USER,
    WEATHER_QUEUE,
    WEATHER_ROUTING_KEY,
    build_batch,
    build_batches,
)

logger = logging.getLogger("scheduler")


def create_rabbitmq_connection() -> pika.BlockingConnection:
    """Create a blocking RabbitMQ connection using configured credentials."""
    creds = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    return pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_HOST, port=RABBITMQ_PORT, credentials=creds, heartbeat=60)
    )


def setup_topology(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    """Declare topic exchange, durable queues, and routing-key bindings."""
    # durable=True agar exchange, antrean, dan binding tidak hilang jika broker RabbitMQ restart
    channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type=EXCHANGE_TYPE, durable=True)
    for queue, rk in ((DENGUE_QUEUE, DENGUE_ROUTING_KEY), (WEATHER_QUEUE, WEATHER_ROUTING_KEY)):
        channel.queue_declare(queue=queue, durable=True)
        channel.queue_bind(exchange=EXCHANGE_NAME, queue=queue, routing_key=rk)


def publish_batch(channel: pika.adapters.blocking_connection.BlockingChannel, batch: dict[str, Any]) -> None:
    """Publish both dengue and weather jobs for a single province-month batch."""
    # delivery_mode=2 menandai pesan persisten agar tidak hilang di memori broker sebelum di-ACK
    props = pika.BasicProperties(delivery_mode=2, content_type="application/json")
    for rk, key in ((DENGUE_ROUTING_KEY, "dengue_job"), (WEATHER_ROUTING_KEY, "weather_job")):
        payload = batch[key]
        channel.basic_publish(exchange=EXCHANGE_NAME, routing_key=rk, body=json.dumps(payload), properties=props)
        logger.info("Published %s -> %s (%s)", payload["job_id"], rk, batch["batch_id"])


def publish_batches(batches: list[dict[str, Any]]) -> int:
    """Publish a list of batches in one connection and return total job count."""
    conn = create_rabbitmq_connection()
    try:
        ch = conn.channel()
        setup_topology(ch)
        for batch in batches:
            publish_batch(ch, batch)
        return len(batches) * 2
    finally:
        conn.close()


def run_scheduled(interval_seconds: int = 10, max_batches: int | None = None) -> None:
    """Run APScheduler to emit one province-month batch every interval_seconds."""
    if max_batches is not None and max_batches <= 0:
        return
    demo_first = build_batch(DEMO_PROVINCE_CODE, DEMO_MONTH)
    queue_batches = [demo_first, *(b for b in build_batches() if b["batch_id"] != demo_first["batch_id"])]
    idx = 0
    scheduler = BlockingScheduler()

    def _emit_next() -> None:
        nonlocal idx
        publish_batches([queue_batches[idx % len(queue_batches)]])
        idx += 1
        if max_batches is not None and idx >= max_batches:
            logger.info("Published final scheduled batch (%d/%d).", idx, max_batches)
            if scheduler.running:
                scheduler.shutdown(wait=False)

    logger.info("Starting APScheduler (interval=%ds, first=%s)", interval_seconds, demo_first["batch_id"])
    # Kirim batch pertama segera agar demo tidak menunggu jeda interval awal
    _emit_next()
    if max_batches is None or idx < max_batches:
        scheduler.add_job(_emit_next, "interval", seconds=interval_seconds, id="etl_batch_emitter")
        try:
            scheduler.start()
        except (KeyboardInterrupt, SystemExit):
            logger.info("Scheduler stopped.")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description="ETL Scheduler & RabbitMQ Producer")
    parser.add_argument("--once", action="store_true", help="Publish all configured batches immediately and exit.")
    parser.add_argument("--demo-one", action="store_true", help="Publish only Jawa Timur 2023-01 batch and exit.")
    parser.add_argument("--interval", type=int, default=10, help="Scheduler interval in seconds (default: 10).")
    parser.add_argument("--max-batches", type=int, default=None, help="Optional max batches to emit in scheduled mode.")
    args = parser.parse_args()

    if args.demo_one:
        logger.info("Published %d demo jobs.", publish_batches([build_batch(DEMO_PROVINCE_CODE, DEMO_MONTH)]))
    elif args.once:
        logger.info("Published %d jobs across all batches.", publish_batches(build_batches()))
    else:
        run_scheduled(interval_seconds=args.interval, max_batches=args.max_batches)


if __name__ == "__main__":
    main()
