"""Validation of raw Kafka payloads into :class:`SensorReading` objects.

Pure Python, no Kafka or database imports. Every rejected message raises
:class:`ValidationError` with a short machine-readable ``reason`` that ends up in
the ``dead_letters`` table. Rules are checked in the order listed in the README.
"""

from __future__ import annotations

import json
import math
import re
from datetime import UTC, datetime

from pipeline.models import SensorReading

REQUIRED_FIELDS = ("event_id", "event_time", "sensor_id", "temperature_c")
MAX_PAYLOAD_BYTES = 10_000
TEMPERATURE_MIN_C = -50.0
TEMPERATURE_MAX_C = 150.0

UUID_PATTERN = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
SENSOR_ID_PATTERN = re.compile(r"sensor-[0-9]{3}")
TIMESTAMP_PATTERN = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})"
)


class ValidationError(ValueError):
    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason
        self.detail = detail


def parse_timestamp(raw: object) -> datetime:
    if not isinstance(raw, str) or not TIMESTAMP_PATTERN.fullmatch(raw):
        raise ValidationError("invalid_timestamp", f"expected ISO-8601 with timezone, got {raw!r}")
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise ValidationError("invalid_timestamp", str(exc)) from exc
    return parsed.astimezone(UTC)


def parse_temperature(raw: object) -> float:
    # bool is a subclass of int in Python, but true/false is not a temperature.
    if isinstance(raw, bool) or not isinstance(raw, int | float):
        raise ValidationError("invalid_value", f"temperature_c must be a number, got {raw!r}")
    try:
        value = float(raw)
    except OverflowError as exc:
        raise ValidationError("invalid_value", "temperature_c is too large") from exc
    if not math.isfinite(value):
        raise ValidationError("invalid_value", f"temperature_c must be finite, got {raw!r}")
    if not TEMPERATURE_MIN_C <= value <= TEMPERATURE_MAX_C:
        raise ValidationError(
            "value_out_of_range",
            f"temperature_c {value} outside [{TEMPERATURE_MIN_C}, {TEMPERATURE_MAX_C}]",
        )
    return value


def parse_reading(value: bytes | None, key: str | None) -> SensorReading:
    """Decode, parse and validate one message. Raises :class:`ValidationError`."""
    if not value:
        raise ValidationError("empty_payload", "message has no value")
    if len(value) > MAX_PAYLOAD_BYTES:
        raise ValidationError("payload_too_large", f"{len(value)} bytes")
    try:
        text = value.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValidationError("invalid_encoding", str(exc)) from exc
    try:
        data = json.loads(text)
    except (ValueError, RecursionError) as exc:
        raise ValidationError("invalid_json", str(exc)[:200]) from exc
    if not isinstance(data, dict):
        raise ValidationError("not_an_object", f"top-level JSON is {type(data).__name__}")

    missing = [name for name in REQUIRED_FIELDS if data.get(name) is None]
    if missing:
        raise ValidationError("missing_field", ",".join(missing))

    event_id = data["event_id"]
    if not isinstance(event_id, str) or not UUID_PATTERN.fullmatch(event_id):
        raise ValidationError("invalid_event_id", f"expected lowercase UUID, got {event_id!r}")

    sensor_id = data["sensor_id"]
    if not isinstance(sensor_id, str) or not SENSOR_ID_PATTERN.fullmatch(sensor_id):
        raise ValidationError("invalid_sensor_id", f"expected sensor-NNN, got {sensor_id!r}")

    event_time = parse_timestamp(data["event_time"])
    temperature = parse_temperature(data["temperature_c"])

    # The message key decides the partition and therefore the ordering
    # guarantee; a payload that disagrees with its key cannot be trusted.
    if key != sensor_id:
        raise ValidationError("key_mismatch", f"key {key!r} != sensor_id {sensor_id!r}")

    return SensorReading(
        event_id=event_id,
        event_time=event_time,
        sensor_id=sensor_id,
        temperature_c=temperature,
    )
