from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest

from pipeline.models import RawMessage

T0 = datetime(2026, 1, 1, tzinfo=UTC)
WINDOW = timedelta(seconds=60)
LATENESS = timedelta(seconds=30)


def at(seconds: float) -> datetime:
    return T0 + timedelta(seconds=seconds)


def payload(sensor: str = "sensor-001", seconds: float = 0.0, value: float = 20.0,
            event_id: str | None = None) -> dict[str, object]:
    return {
        "event_id": event_id or f"00000000-0000-4000-8000-{int(seconds * 1000):012d}",
        "event_time": at(seconds).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "sensor_id": sensor,
        "temperature_c": value,
    }


class MessageFactory:
    """Builds RawMessages with increasing offsets per partition."""

    def __init__(self, topic: str = "t") -> None:
        self.topic = topic
        self.offsets: dict[int, int] = {}

    def __call__(self, doc: dict[str, object] | str | bytes | None, key: str | None = "sensor-001",
                 partition: int = 0) -> RawMessage:
        if isinstance(doc, dict):
            value: bytes | None = json.dumps(doc).encode()
        elif isinstance(doc, str):
            value = doc.encode()
        else:
            value = doc
        offset = self.offsets.get(partition, 0)
        self.offsets[partition] = offset + 1
        return RawMessage(self.topic, partition, offset, key, value)


@pytest.fixture
def make_message() -> MessageFactory:
    return MessageFactory()
