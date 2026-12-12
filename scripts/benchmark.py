#!/usr/bin/env python
"""Throughput benchmark (run inside Docker: `docker compose run --rm benchmark`).

Uses its own topic and its own database (``<POSTGRES_DB>_bench``), so the demo
data is not touched. Steps:

1. generate a larger stream with the normal simulator + fault injection,
2. preload it into a fresh topic as fast as possible (producer throughput),
3. run the pure processing step in memory, with no Kafka and no DB (CPU ceiling),
4. run the real consumer end to end for several batch sizes, each time starting
   from empty tables, and report records/s plus where the time went.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import psycopg

from pipeline.config import ConsumerSettings, KafkaSettings, PostgresSettings, WindowSettings
from pipeline.consumer import PipelineConsumer
from pipeline.db import connect
from pipeline.faults import FaultConfig, inject_faults
from pipeline.kafka_io import ensure_topic, new_producer, wait_for_broker
from pipeline.migrate import apply_migrations
from pipeline.models import RawMessage
from pipeline.processor import StreamProcessor
from pipeline.simulator import SimulationConfig, simulate_readings
from pipeline.windowing import TumblingWindowAggregator

log = logging.getLogger("benchmark")
TABLES = "window_aggregates, late_events, dead_letters, consumer_offsets, entity_watermarks"


def prepare_database(base: PostgresSettings) -> PostgresSettings:
    bench = replace(base, dbname=f"{base.dbname}_bench")
    with psycopg.connect(**base.connect_kwargs(), autocommit=True) as conn:
        conn.execute(f'DROP DATABASE IF EXISTS "{bench.dbname}" WITH (FORCE)')
        conn.execute(f'CREATE DATABASE "{bench.dbname}"')
    with connect(bench) as conn:
        apply_migrations(conn, Path("migrations"))
    return bench


def main() -> int:
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--sensors", type=int, default=200)
    parser.add_argument("--minutes", type=int, default=180)
    parser.add_argument("--batch-sizes", default="100,500,2000")
    parser.add_argument("--output", default="data/benchmark.json")
    args = parser.parse_args()

    windows = WindowSettings.from_env()
    kafka = replace(KafkaSettings.from_env(), topic=f"bench-{int(time.time())}")
    postgres = prepare_database(PostgresSettings.from_env())

    readings = simulate_readings(SimulationConfig(seed=7, sensors=args.sensors,
                                                  duration=timedelta(minutes=args.minutes)))
    records = inject_faults(readings, FaultConfig(seed=7, window_size=windows.window_size,
                                                  allowed_lateness=windows.allowed_lateness))
    print(f"generated {len(records)} records ({args.sensors} sensors x {args.minutes} min)")

    # 2. producer throughput
    ensure_topic(wait_for_broker(kafka), kafka)
    producer = new_producer(kafka)
    started = time.perf_counter()
    for record in records:
        while True:
            try:
                producer.produce(kafka.topic, key=record.key.encode(), value=record.value.encode())
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
    producer.flush(120)
    produce_s = time.perf_counter() - started
    results: dict[str, object] = {
        "records": len(records),
        "producer_records_per_s": round(len(records) / produce_s),
    }
    print(f"producer: {len(records) / produce_s:,.0f} records/s ({produce_s:.1f} s)")

    # 3. pure processing ceiling (validation + windowing, no I/O)
    # Any stable key -> partition mapping works here; offsets only need to grow.
    raw = [
        RawMessage(kafka.topic, sum(r.key.encode()) % kafka.partitions, offset, r.key,
                   r.value.encode())
        for offset, r in enumerate(records)
    ]
    processor = StreamProcessor(TumblingWindowAggregator(windows.window_size,
                                                         windows.allowed_lateness))
    started = time.perf_counter()
    for i in range(0, len(raw), 500):
        processor.process_batch(raw[i:i + 500])
    cpu_s = time.perf_counter() - started
    results["in_memory_records_per_s"] = round(len(raw) / cpu_s)
    print(f"in-memory processing only: {len(raw) / cpu_s:,.0f} records/s")

    # 4. end to end, per batch size
    runs = []
    base_consumer = ConsumerSettings.from_env()
    for batch_size in [int(b) for b in args.batch_sizes.split(",")]:
        with connect(postgres) as conn, conn.transaction():
            conn.execute(f"TRUNCATE {TABLES}")
        consumer = PipelineConsumer(
            replace(kafka, consumer_group=f"{kafka.topic}-b{batch_size}"),
            windows,
            postgres,
            replace(base_consumer, batch_size=batch_size, heartbeat_file="/tmp/bench.heartbeat",
                    stats_interval_seconds=3600, crash_after_batches=0),
        )
        stats = consumer.run(exit_when_idle_s=5)
        busy = stats.busy_seconds
        share = {k: round(100 * v / busy, 1) for k, v in stats.seconds.items()} if busy else {}
        run = {"batch_size": batch_size, "records": stats.messages, "seconds": round(busy, 2),
               "records_per_s": round(stats.events_per_second), "batches": stats.batches,
               "time_share_percent": share}
        runs.append(run)
        print(f"end-to-end batch={batch_size}: {stats.events_per_second:,.0f} records/s "
              f"({stats.messages} records in {busy:.1f} s, {stats.batches} batches) "
              f"time share {share}")
    results["end_to_end"] = runs

    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    Path(args.output).write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"saved {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
