"""Turns a batch of raw Kafka records into one atomic database write.

Pure Python: the consumer hands in :class:`RawMessage` objects and gets back a
:class:`BatchResult`, which the sink writes in a single transaction. Keeping
this step free of Kafka and PostgreSQL makes the whole decision logic
(validation, windowing, lateness, offsets, restart behaviour) unit-testable.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime

from pipeline.models import (
    DeadLetter,
    EntityState,
    LateEvent,
    RawMessage,
    WindowAggregate,
)
from pipeline.validation import ValidationError, parse_reading
from pipeline.windowing import TumblingWindowAggregator, WindowState


@dataclass
class BatchResult:
    windows: list[WindowAggregate] = field(default_factory=list)
    late_events: list[LateEvent] = field(default_factory=list)
    dead_letters: list[DeadLetter] = field(default_factory=list)
    entity_states: list[EntityState] = field(default_factory=list)
    offsets: dict[int, int] = field(default_factory=dict)  # partition -> next offset
    accepted: int = 0
    skipped: int = 0  # redelivered records whose effect is already in the database

    @property
    def processed(self) -> int:
        return self.accepted + len(self.late_events) + len(self.dead_letters)

    @property
    def has_writes(self) -> bool:
        return bool(self.offsets)


@dataclass
class RestoredState:
    """Everything the processor needs to continue exactly where it stopped."""

    offsets: dict[int, int] = field(default_factory=dict)
    entities: list[EntityState] = field(default_factory=list)
    open_windows: list[WindowAggregate] = field(default_factory=list)


def safe_text(value: bytes | None) -> str:
    """Decode bytes for storage; PostgreSQL TEXT cannot hold NUL characters."""
    if value is None:
        return ""
    return value.decode("utf-8", errors="replace").replace("\x00", "�")


def _snapshot(state: WindowState, *, closed: bool) -> WindowAggregate:
    return WindowAggregate(
        sensor_id=state.sensor_id,
        window_start=state.window_start,
        window_end=state.window_end,
        event_count=state.count,
        value_sum=state.value_sum,
        is_closed=closed,
    )


class StreamProcessor:
    def __init__(self, aggregator: TumblingWindowAggregator) -> None:
        self.aggregator = aggregator
        self._next_offset: dict[int, int] = {}
        self._sensor_partition: dict[str, int] = {}

    # -- lifecycle -------------------------------------------------------
    def restore(self, state: RestoredState) -> None:
        self._next_offset.update(state.offsets)
        windows_by_sensor: dict[str, list[WindowState]] = defaultdict(list)
        for w in state.open_windows:
            windows_by_sensor[w.sensor_id].append(
                WindowState(w.sensor_id, w.window_start, w.window_end, w.event_count, w.value_sum)
            )
        for entity in state.entities:
            self._sensor_partition[entity.sensor_id] = entity.partition
            self.aggregator.restore(
                entity.sensor_id, entity.max_event_time, windows_by_sensor[entity.sensor_id]
            )

    def forget_partitions(self, partitions: Iterable[int]) -> None:
        revoked = set(partitions)
        for partition in revoked:
            self._next_offset.pop(partition, None)
        for sensor_id, partition in list(self._sensor_partition.items()):
            if partition in revoked:
                self.aggregator.forget(sensor_id)
                del self._sensor_partition[sensor_id]

    def next_offset(self, partition: int) -> int | None:
        return self._next_offset.get(partition)

    # -- processing ------------------------------------------------------
    def process_batch(self, messages: Iterable[RawMessage]) -> BatchResult:
        result = BatchResult()
        touched: dict[tuple[str, datetime], WindowAggregate] = {}
        dirty: set[tuple[str, datetime]] = set()
        entities: dict[str, EntityState] = {}

        for msg in messages:
            expected = self._next_offset.get(msg.partition)
            if expected is not None and msg.offset < expected:
                # Already applied and committed to the database in an earlier
                # transaction (e.g. we crashed before the Kafka offset commit).
                result.skipped += 1
                continue
            self._next_offset[msg.partition] = msg.offset + 1
            result.offsets[msg.partition] = msg.offset + 1

            try:
                reading = parse_reading(msg.value, msg.key)
            except ValidationError as exc:
                result.dead_letters.append(
                    DeadLetter(
                        topic=msg.topic,
                        partition=msg.partition,
                        offset=msg.offset,
                        message_key=msg.key,
                        raw_payload=safe_text(msg.value),
                        reason=exc.reason,
                        detail=exc.detail[:500],
                    )
                )
                continue

            sensor = reading.sensor_id
            assignment = self.aggregator.add(sensor, reading.event_time, reading.temperature_c)
            if not assignment.accepted:
                assert assignment.watermark is not None
                result.late_events.append(
                    LateEvent(
                        topic=msg.topic,
                        partition=msg.partition,
                        offset=msg.offset,
                        reading=reading,
                        window_start=assignment.window_start,
                        window_end=assignment.window_end,
                        watermark=assignment.watermark,
                    )
                )
                continue

            result.accepted += 1
            dirty.add((sensor, assignment.window_start))
            for closed in self.aggregator.pop_closed(sensor):
                key = (sensor, closed.window_start)
                touched[key] = _snapshot(closed, closed=True)
                dirty.discard(key)

            self._sensor_partition[sensor] = msg.partition
            max_event_time = self.aggregator.max_event_time(sensor)
            assert max_event_time is not None
            entities[sensor] = EntityState(sensor, msg.partition, max_event_time)

        for sensor, start in dirty:
            state = self.aggregator.open_window(sensor, start)
            assert state is not None
            touched[(sensor, start)] = _snapshot(state, closed=False)

        result.windows = [touched[k] for k in sorted(touched)]
        result.entity_states = [entities[k] for k in sorted(entities)]
        return result
