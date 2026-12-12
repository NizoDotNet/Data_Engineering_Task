"""Plain data classes shared by the pure logic and the I/O adapters."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class RawMessage:
    """A Kafka record reduced to what the processor needs (no Kafka types)."""

    topic: str
    partition: int
    offset: int
    key: str | None
    value: bytes | None


@dataclass(frozen=True, slots=True)
class SensorReading:
    """A validated event."""

    event_id: str
    event_time: datetime  # timezone-aware, UTC
    sensor_id: str
    temperature_c: float


@dataclass(frozen=True, slots=True)
class DeadLetter:
    topic: str
    partition: int
    offset: int
    message_key: str | None
    raw_payload: str
    reason: str
    detail: str


@dataclass(frozen=True, slots=True)
class LateEvent:
    topic: str
    partition: int
    offset: int
    reading: SensorReading
    window_start: datetime
    window_end: datetime
    watermark: datetime


@dataclass(frozen=True, slots=True)
class WindowAggregate:
    """Absolute (not incremental) state of one window, ready for an upsert."""

    sensor_id: str
    window_start: datetime
    window_end: datetime
    event_count: int
    value_sum: float
    is_closed: bool

    @property
    def value_avg(self) -> float:
        return self.value_sum / self.event_count


@dataclass(frozen=True, slots=True)
class EntityState:
    """Per-sensor watermark input, persisted so a restart resumes exactly."""

    sensor_id: str
    partition: int
    max_event_time: datetime
