"""Producer CLI: generate the replay file and replay it into Kafka.

Usage::

    python -m pipeline.producer generate [--force]   # write data/replay.jsonl
    python -m pipeline.producer replay [--speed 60]  # send the file to Kafka
    python -m pipeline.producer run                  # generate if needed, then replay

``run`` is what ``docker compose up`` executes. It refuses to replay into a topic
that already holds records (unless FORCE_REPLAY=true), so restarting the stack
never duplicates the stream.
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from datetime import timedelta
from pathlib import Path

from pipeline import health
from pipeline.config import (
    FaultSettings,
    KafkaSettings,
    ProducerSettings,
    SimulationSettings,
    WindowSettings,
)
from pipeline.faults import FaultConfig, ReplayRecord, inject_faults, summarize
from pipeline.replay_file import read_meta, read_replay_file, replay, write_replay_file
from pipeline.simulator import SimulationConfig, simulate_readings

log = logging.getLogger("producer")


def generation_meta() -> dict[str, object]:
    sim = SimulationSettings.from_env()
    faults = FaultSettings.from_env()
    windows = WindowSettings.from_env()
    return {
        "seed": sim.seed,
        "sensors": sim.sensors,
        "start": sim.start.isoformat(),
        "duration_minutes": sim.duration_minutes,
        "interval_seconds": sim.interval_seconds,
        "late_ratio": faults.late_ratio,
        "very_late_share": faults.very_late_share,
        "malformed_ratio": faults.malformed_ratio,
        "malformed_burst": faults.malformed_burst,
        "window_size_seconds": windows.window_size_seconds,
        "allowed_lateness_seconds": windows.allowed_lateness_seconds,
    }


def build_records() -> list[ReplayRecord]:
    sim = SimulationSettings.from_env()
    faults = FaultSettings.from_env()
    windows = WindowSettings.from_env()
    readings = simulate_readings(
        SimulationConfig(
            seed=sim.seed,
            sensors=sim.sensors,
            start=sim.start,
            duration=timedelta(minutes=sim.duration_minutes),
            interval=timedelta(seconds=sim.interval_seconds),
        )
    )
    return inject_faults(
        readings,
        FaultConfig(
            seed=sim.seed,
            late_ratio=faults.late_ratio,
            very_late_share=faults.very_late_share,
            malformed_ratio=faults.malformed_ratio,
            malformed_burst=faults.malformed_burst,
            window_size=windows.window_size,
            allowed_lateness=windows.allowed_lateness,
        ),
    )


def generate(path: Path, force: bool = False) -> Path:
    meta = generation_meta()
    existing = read_meta(path)
    if path.exists() and not force and existing is not None:
        stored = {k: v for k, v in existing.items() if k != "sha256"}
        if stored == meta:
            log.info("replay file %s is up to date (sha256 %s)", path, existing.get("sha256"))
            return path
        log.info("settings changed since %s was written, regenerating", path)
    records = build_records()
    sha = write_replay_file(path, records, meta)
    log.info("wrote %s: %s (sha256 %s)", path, summarize(records), sha)
    return path


def replay_to_kafka(path: Path, speed: float, force: bool, heartbeat_file: str) -> int:
    # Imported lazily so `generate` works without a Kafka client installed.
    from pipeline.kafka_io import ensure_topic, new_producer, topic_end_offsets, wait_for_broker

    kafka = KafkaSettings.from_env()
    admin = wait_for_broker(kafka)
    ensure_topic(admin, kafka)

    already = sum(topic_end_offsets(kafka).values())
    if already and not force:
        log.warning(
            "topic %s already holds %d records; skipping replay to avoid duplicates "
            "(set FORCE_REPLAY=true to send the file again)", kafka.topic, already
        )
        return 0

    records = read_replay_file(path)
    producer = new_producer(kafka)
    failures: list[str] = []

    def on_delivery(err, _msg) -> None:  # noqa: ANN001 - confluent-kafka callback
        if err is not None:
            failures.append(str(err))

    last_beat = 0.0

    def send(record: ReplayRecord) -> None:
        nonlocal last_beat
        while True:
            try:
                producer.produce(
                    kafka.topic,
                    key=record.key.encode("utf-8"),
                    value=record.value.encode("utf-8"),
                    on_delivery=on_delivery,
                )
                break
            except BufferError:
                producer.poll(0.2)  # local queue full: wait for deliveries
        producer.poll(0)
        now = time.monotonic()
        if now - last_beat > 1.0:
            health.beat(heartbeat_file)
            last_beat = now
            if record.seq % 5000 == 0:
                log.info("sent %d / %d records", record.seq, len(records))

    log.info("replaying %d records into %s at %s", len(records), kafka.topic,
             f"{speed:g}x event-time speed" if speed > 0 else "maximum speed")
    started = time.monotonic()
    sent = replay(records, send, speed, clock=time.monotonic, sleep=time.sleep)
    remaining = producer.flush(60)
    elapsed = time.monotonic() - started
    if remaining or failures:
        log.error("%d records not delivered, %d delivery errors: %s",
                  remaining, len(failures), failures[:5])
        return 1
    log.info("replay finished: %d records in %.1f s (%.0f records/s)",
             sent, elapsed, sent / elapsed if elapsed else 0)
    return 0


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = ProducerSettings.from_env()
    parser = argparse.ArgumentParser(prog="pipeline.producer")
    parser.add_argument("command", choices=["generate", "replay", "run"])
    parser.add_argument("--file", default=settings.replay_file)
    parser.add_argument("--speed", type=float, default=settings.replay_speed,
                        help="replay speed factor; 60 = one hour of data per minute, 0 = max")
    parser.add_argument("--force", action="store_true", default=settings.force_replay,
                        help="regenerate the file / replay into a non-empty topic")
    args = parser.parse_args(argv)
    path = Path(args.file)
    health.beat(settings.heartbeat_file)

    if args.command == "generate":
        generate(path, force=args.force)
        return 0
    if args.command == "replay":
        if not path.exists():
            log.error("replay file %s does not exist; run `generate` first", path)
            return 1
        return replay_to_kafka(path, args.speed, args.force, settings.heartbeat_file)
    generate(path)
    return replay_to_kafka(path, args.speed, args.force, settings.heartbeat_file)


if __name__ == "__main__":
    sys.exit(main())
