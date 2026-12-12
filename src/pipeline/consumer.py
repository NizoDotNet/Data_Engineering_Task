"""Kafka consumer: validate -> window -> write to PostgreSQL -> commit offset.

Per batch the order is always

1. ``processor.process_batch``   pure logic, builds one BatchResult
2. ``sink.write_batch``          ONE database transaction: results + offsets + watermarks
3. ``consumer.commit``           Kafka offset commit, only after step 2 succeeded

The database is the source of truth for the consumer position. When partitions
are assigned (start-up, restart, rebalance) the consumer reloads offsets,
watermarks and open windows from PostgreSQL and seeks Kafka to the stored
offset (``_on_assign``). A crash between steps 2 and 3 therefore loses nothing
and double-counts nothing.
"""

from __future__ import annotations

import logging
import os
import signal
import sys
import time
from dataclasses import dataclass, field

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaException, Message, TopicPartition

from pipeline import health
from pipeline.config import ConsumerSettings, KafkaSettings, PostgresSettings, WindowSettings
from pipeline.kafka_io import consumer_config
from pipeline.models import RawMessage
from pipeline.processor import BatchResult, StreamProcessor
from pipeline.sink import PostgresSink
from pipeline.windowing import TumblingWindowAggregator

log = logging.getLogger("consumer")


class FatalStateError(RuntimeError):
    """The stored state does not match the topic (e.g. topic recreated)."""


@dataclass
class RunStats:
    messages: int = 0
    accepted: int = 0
    late: int = 0
    dead_letters: int = 0
    skipped: int = 0
    batches: int = 0
    first_message_at: float | None = None
    last_commit_at: float | None = None
    seconds: dict[str, float] = field(
        default_factory=lambda: {"poll": 0.0, "process": 0.0, "db_write": 0.0, "kafka_commit": 0.0}
    )

    def add(self, result: BatchResult) -> None:
        self.batches += 1
        self.messages += result.processed + result.skipped
        self.accepted += result.accepted
        self.late += len(result.late_events)
        self.dead_letters += len(result.dead_letters)
        self.skipped += result.skipped

    @property
    def busy_seconds(self) -> float:
        if self.first_message_at is None or self.last_commit_at is None:
            return 0.0
        return self.last_commit_at - self.first_message_at

    @property
    def events_per_second(self) -> float:
        busy = self.busy_seconds
        return self.messages / busy if busy > 0 else 0.0


def to_raw(msg: Message) -> RawMessage:
    key = msg.key()
    return RawMessage(
        topic=msg.topic(),
        partition=msg.partition(),
        offset=msg.offset(),
        key=key.decode("utf-8", errors="replace") if key is not None else None,
        value=msg.value(),
    )


class PipelineConsumer:
    def __init__(
        self,
        kafka: KafkaSettings,
        windows: WindowSettings,
        postgres: PostgresSettings,
        settings: ConsumerSettings,
    ) -> None:
        self.kafka = kafka
        self.settings = settings
        self.sink = PostgresSink(postgres)
        self.processor = StreamProcessor(
            TumblingWindowAggregator(windows.window_size, windows.allowed_lateness)
        )
        self.consumer = Consumer(consumer_config(kafka))
        self.stats = RunStats()
        self.running = True
        self._db_commits = 0

    # -- rebalance callbacks ---------------------------------------------
    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        ids = [p.partition for p in partitions]
        state = self.sink.load_state(self.kafka.topic, ids)
        self.processor.restore(state)
        for tp in partitions:
            stored = state.offsets.get(tp.partition)
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            if stored is not None and stored > high:
                raise FatalStateError(
                    f"database says partition {tp.partition} was read up to offset {stored}, "
                    f"but the topic only has {high} records. The topic was recreated while the "
                    "database was kept; reset both with `docker compose down -v`."
                )
            if stored is not None and stored < low:
                log.warning("partition %d: offsets %d..%d were deleted by retention",
                            tp.partition, stored, low - 1)
            # The database, not Kafka's committed offset, decides where to resume.
            tp.offset = stored if stored is not None else OFFSET_BEGINNING
        log.info("assigned partitions %s, resuming at %s (restored %d sensors, %d open windows)",
                 ids, {tp.partition: tp.offset for tp in partitions},
                 len(state.entities), len(state.open_windows))
        consumer.assign(partitions)

    def _on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        # Batches are processed synchronously, so nothing is in flight here.
        self.processor.forget_partitions(p.partition for p in partitions)
        log.info("revoked partitions %s", [p.partition for p in partitions])

    # -- main loop -------------------------------------------------------
    def stop(self, *_args: object) -> None:
        self.running = False

    def run(self, exit_when_idle_s: float | None = None) -> RunStats:
        self.consumer.subscribe([self.kafka.topic], on_assign=self._on_assign,
                                on_revoke=self._on_revoke)
        last_stats = time.monotonic()
        last_message = time.monotonic()
        unlogged = False
        try:
            while self.running:
                health.beat(self.settings.heartbeat_file)
                t0 = time.monotonic()
                messages = self.consumer.consume(
                    num_messages=self.settings.batch_size,
                    timeout=self.settings.poll_timeout_seconds,
                )
                t1 = time.monotonic()
                raw = []
                for msg in messages:
                    if msg.error() is not None:
                        log.warning("kafka error: %s", msg.error())
                        continue
                    raw.append(to_raw(msg))
                if not raw:
                    if unlogged and t1 - last_message > 2 * self.settings.poll_timeout_seconds:
                        self._log_stats()  # caught up: report once, then stay quiet
                        unlogged = False
                    if exit_when_idle_s is not None and self.stats.messages and \
                            t1 - last_message > exit_when_idle_s:
                        log.info("idle for %.0f s, stopping", exit_when_idle_s)
                        break
                    continue
                last_message = t1
                unlogged = True
                if self.stats.first_message_at is None:
                    self.stats.first_message_at = t0
                self.stats.seconds["poll"] += t1 - t0
                self._handle_batch(raw)

                if time.monotonic() - last_stats >= self.settings.stats_interval_seconds:
                    last_stats = time.monotonic()
                    self._log_stats()
                    unlogged = False
        finally:
            self._log_stats()
            self.consumer.close()
            self.sink.close()
        return self.stats

    def _handle_batch(self, raw: list[RawMessage]) -> None:
        t0 = time.monotonic()
        result = self.processor.process_batch(raw)
        t1 = time.monotonic()
        if result.has_writes:
            # (1) results + offsets + watermarks in ONE database transaction
            self.sink.write_batch(self.kafka.topic, result)
            self._db_commits += 1
        t2 = time.monotonic()
        self._maybe_crash()
        if result.has_writes:
            # (2) only now tell Kafka. If we die before this line, Kafka's committed
            # offset lags behind; on restart _on_assign seeks to the database offset
            # instead, and StreamProcessor skips anything below it anyway.
            self._commit_kafka(result)
        t3 = time.monotonic()
        self.stats.add(result)
        self.stats.last_commit_at = t3
        self.stats.seconds["process"] += t1 - t0
        self.stats.seconds["db_write"] += t2 - t1
        self.stats.seconds["kafka_commit"] += t3 - t2

    def _commit_kafka(self, result: BatchResult) -> None:
        offsets = [TopicPartition(self.kafka.topic, p, o) for p, o in sorted(result.offsets.items())]
        try:
            self.consumer.commit(offsets=offsets, asynchronous=False)
        except KafkaException as exc:
            # Not fatal: the database already holds the authoritative offsets.
            log.warning("kafka offset commit failed (database offsets remain valid): %s", exc)

    def _maybe_crash(self) -> None:
        limit = self.settings.crash_after_batches
        if limit and self._db_commits >= limit:
            log.error("CRASH_AFTER_BATCHES=%d reached: exiting after the database commit and "
                      "before the Kafka offset commit", limit)
            logging.shutdown()
            os._exit(137)

    def _log_stats(self) -> None:
        s = self.stats
        log.info("processed=%d accepted=%d late=%d dead_letters=%d skipped=%d batches=%d "
                 "rate=%.0f msg/s timings=%s", s.messages, s.accepted, s.late, s.dead_letters,
                 s.skipped, s.batches, s.events_per_second,
                 {k: round(v, 2) for k, v in s.seconds.items()})


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    windows = WindowSettings.from_env()
    log.info("window size %ss, allowed lateness %ss",
             windows.window_size_seconds, windows.allowed_lateness_seconds)
    pipeline = PipelineConsumer(
        KafkaSettings.from_env(), windows, PostgresSettings.from_env(), ConsumerSettings.from_env()
    )
    signal.signal(signal.SIGTERM, pipeline.stop)
    signal.signal(signal.SIGINT, pipeline.stop)
    try:
        pipeline.run()
    except FatalStateError as exc:
        log.critical("%s", exc)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
