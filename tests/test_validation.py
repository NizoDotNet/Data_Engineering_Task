import json
from datetime import UTC, datetime

import pytest

from conftest import payload
from pipeline.validation import ValidationError, parse_reading


def encode(doc) -> bytes:
    return json.dumps(doc).encode()


def reason_of(value: bytes | None, key: str | None = "sensor-001") -> str:
    with pytest.raises(ValidationError) as info:
        parse_reading(value, key)
    return info.value.reason


def test_valid_reading_is_parsed():
    reading = parse_reading(encode(payload(seconds=1.5, value=21.25)), "sensor-001")
    assert reading.sensor_id == "sensor-001"
    assert reading.temperature_c == 21.25
    assert reading.event_time == datetime(2026, 1, 1, 0, 0, 1, 500000, tzinfo=UTC)


def test_offset_timestamps_are_converted_to_utc():
    doc = payload() | {"event_time": "2026-01-01T03:00:00+03:00"}
    assert parse_reading(encode(doc), "sensor-001").event_time == datetime(2026, 1, 1, tzinfo=UTC)


def test_integer_temperature_is_accepted():
    assert parse_reading(encode(payload() | {"temperature_c": 20}), "sensor-001").temperature_c == 20.0


def test_extra_fields_are_ignored():
    assert parse_reading(encode(payload() | {"unit": "C"}), "sensor-001")


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        (None, "empty_payload"),
        (b"", "empty_payload"),
        (b"x" * 10_001, "payload_too_large"),
        (b"\xff\xfe\x00", "invalid_encoding"),
        (b'{"event_id": "abc"', "invalid_json"),
        (b"sensor=1;temp=2", "invalid_json"),
        (b"[1, 2, 3]", "not_an_object"),
        (b'"just a string"', "not_an_object"),
    ],
)
def test_malformed_payloads(value, reason):
    assert reason_of(value) == reason


@pytest.mark.parametrize("field", ["event_id", "event_time", "sensor_id", "temperature_c"])
def test_missing_or_null_field(field):
    doc = payload()
    del doc[field]
    assert reason_of(encode(doc)) == "missing_field"
    assert reason_of(encode(payload() | {field: None})) == "missing_field"


@pytest.mark.parametrize(
    ("override", "reason"),
    [
        ({"event_id": "not-a-uuid"}, "invalid_event_id"),
        ({"event_id": "00000000-0000-4000-8000-00000000000A"}, "invalid_event_id"),
        ({"event_id": 42}, "invalid_event_id"),
        ({"sensor_id": "sensor-7"}, "invalid_sensor_id"),
        ({"sensor_id": 7}, "invalid_sensor_id"),
        ({"event_time": "yesterday"}, "invalid_timestamp"),
        ({"event_time": "2026-13-45T25:61:00Z"}, "invalid_timestamp"),
        ({"event_time": "2026-01-01T00:00:00"}, "invalid_timestamp"),
        ({"event_time": 1767225600}, "invalid_timestamp"),
        ({"event_time": ""}, "invalid_timestamp"),
        ({"temperature_c": "warm"}, "invalid_value"),
        ({"temperature_c": True}, "invalid_value"),
        ({"temperature_c": [21.5]}, "invalid_value"),
        ({"temperature_c": 999.9}, "value_out_of_range"),
        ({"temperature_c": -273.15}, "value_out_of_range"),
        ({"sensor_id": "sensor-002"}, "key_mismatch"),
    ],
)
def test_invalid_fields(override, reason):
    assert reason_of(encode(payload() | override)) == reason


def test_nan_and_huge_numbers_are_invalid():
    text = json.dumps(payload()).replace('"temperature_c": 20.0', '"temperature_c": NaN')
    assert reason_of(text.encode()) == "invalid_value"
    huge = json.dumps(payload()).replace('"temperature_c": 20.0', '"temperature_c": ' + "9" * 400)
    assert reason_of(huge.encode()) == "invalid_value"


def test_missing_key_is_a_key_mismatch():
    assert reason_of(encode(payload()), key=None) == "key_mismatch"


def test_temperature_range_is_inclusive():
    for value in (-50.0, 150.0):
        assert parse_reading(encode(payload(value=value)), "sensor-001").temperature_c == value
