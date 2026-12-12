"""Seeded simulator of indoor temperature sensors.

Each sensor reports roughly every ``interval`` seconds (with a small jitter) a
temperature that follows a slow sine wave around a per-sensor baseline plus
Gaussian noise. All randomness comes from one ``random.Random(seed)``, so the
same configuration always yields byte-identical events, including event ids.
"""

from __future__ import annotations

import math
import random
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta


@dataclass(frozen=True)
class SimulationConfig:
    seed: int = 42
    sensors: int = 50
    start: datetime = datetime(2026, 1, 1, tzinfo=UTC)
    duration: timedelta = timedelta(hours=2)
    interval: timedelta = timedelta(seconds=10)

    def __post_init__(self) -> None:
        if not 1 <= self.sensors <= 1000:
            raise ValueError("sensors must be between 1 and 1000 (ids are sensor-000..999)")
        if self.interval <= timedelta(0) or self.duration <= timedelta(0):
            raise ValueError("interval and duration must be positive")
        if self.start.tzinfo is None:
            raise ValueError("start must be timezone-aware")


@dataclass(frozen=True, slots=True)
class SimulatedReading:
    event_time: datetime
    payload: dict[str, object]  # the JSON document that is sent to Kafka


def sensor_name(index: int) -> str:
    return f"sensor-{index:03d}"


def format_timestamp(value: datetime) -> str:
    """ISO-8601 in UTC with millisecond precision and a ``Z`` suffix."""
    return value.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def simulate_readings(config: SimulationConfig) -> list[SimulatedReading]:
    rng = random.Random(config.seed)
    interval_s = config.interval.total_seconds()
    steps = int(config.duration / config.interval)
    readings: list[SimulatedReading] = []

    for index in range(config.sensors):
        sensor_id = sensor_name(index)
        baseline = rng.uniform(15.0, 30.0)
        amplitude = rng.uniform(1.0, 5.0)
        phase = rng.uniform(0.0, interval_s)
        for step in range(steps):
            jitter = rng.uniform(-0.04, 0.04) * interval_s
            seconds = max(0.0, phase + step * interval_s + jitter)
            event_time = config.start + timedelta(milliseconds=round(seconds * 1000))
            temperature = (
                baseline
                + amplitude * math.sin(2 * math.pi * seconds / 3600.0)
                + rng.gauss(0.0, 0.3)
            )
            payload: dict[str, object] = {
                "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
                "event_time": format_timestamp(event_time),
                "sensor_id": sensor_id,
                "temperature_c": round(temperature, 2),
            }
            readings.append(SimulatedReading(event_time, payload))

    readings.sort(key=lambda r: (r.event_time, r.payload["sensor_id"]))
    return readings
