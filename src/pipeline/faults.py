"""Deterministic fault injection: late, out-of-order and malformed events.

The output is the replay stream in *arrival order*. Each record carries an
``arrival_offset_s`` (seconds after the first event) that the producer uses for
pacing, and a ``fault`` label that documents what was injected (ground truth for
analysis only; neither the consumer nor the verifier uses it for decisions).

Injected faults (defaults in :class:`FaultConfig`):

* ``late``: delayed by ``0.2-0.9 x allowed_lateness``. Out of order, but always
  inside the allowance, so it must update its window.
* ``very_late``: delayed by ``2-4 x (window_size + allowed_lateness)``. It
  arrives after its window has closed and must go to ``late_events``.
* ``malformed:<kind>``: payload corrupted in one of :data:`MALFORMED_KINDS`.
* ``malformed:burst``: a run of consecutive garbage messages on one key.

All randomness comes from a ``random.Random`` seeded from ``FaultConfig.seed``,
so the same seed always produces the same stream, byte for byte.
"""

from __future__ import annotations

import json
import random
from collections import Counter
from dataclasses import dataclass
from datetime import timedelta

from pipeline.simulator import SimulatedReading

MALFORMED_KINDS = (
    "truncated_json",
    "not_json",
    "empty_payload",
    "missing_field",
    "wrong_type",
    "nan_value",
    "bad_timestamp",
    "naive_timestamp",
    "out_of_range",
    "bad_sensor_id",
    "bad_event_id",
    "key_mismatch",
)
_REQUIRED = ("event_id", "event_time", "sensor_id", "temperature_c")
_SEED_SALT = 1_000_003  # keeps the fault RNG independent from the simulator RNG


@dataclass(frozen=True)
class FaultConfig:
    seed: int = 42
    late_ratio: float = 0.06
    very_late_share: float = 0.5
    malformed_ratio: float = 0.015
    malformed_burst: int = 40
    window_size: timedelta = timedelta(seconds=60)
    allowed_lateness: timedelta = timedelta(seconds=30)

    def __post_init__(self) -> None:
        for name in ("late_ratio", "very_late_share", "malformed_ratio"):
            value = getattr(self, name)
            if not 0.0 <= value <= 1.0:
                raise ValueError(f"{name} must be within [0, 1], got {value}")
        if self.late_ratio + self.malformed_ratio > 1.0:
            raise ValueError("late_ratio + malformed_ratio must not exceed 1")
        if self.malformed_burst < 0:
            raise ValueError("malformed_burst must not be negative")


@dataclass(frozen=True, slots=True)
class ReplayRecord:
    seq: int
    arrival_offset_s: float
    key: str
    value: str
    fault: str


def encode(payload: dict[str, object]) -> str:
    return json.dumps(payload, separators=(",", ":"))


def corrupt(payload: dict[str, object], kind: str, rng: random.Random) -> str:
    """Return a broken serialisation of ``payload``; every kind fails validation."""
    doc = dict(payload)
    text = encode(doc)
    if kind == "truncated_json":
        return text[: rng.randint(1, len(text) - 2)]
    if kind == "not_json":
        return f"sensor={doc['sensor_id']};temp={doc['temperature_c']};garbage={rng.getrandbits(32):08x}"
    if kind == "empty_payload":
        return ""
    if kind == "missing_field":
        del doc[rng.choice(_REQUIRED)]
    elif kind == "wrong_type":
        doc["temperature_c"] = rng.choice(["warm", "21,5", True, [21.5]])
    elif kind == "nan_value":
        doc["temperature_c"] = float("nan")  # json.dumps writes the literal NaN
    elif kind == "bad_timestamp":
        doc["event_time"] = rng.choice(["not-a-time", "2026-13-45T25:61:00Z", "", 1767225600])
    elif kind == "naive_timestamp":
        doc["event_time"] = str(doc["event_time"]).rstrip("Z")
    elif kind == "out_of_range":
        doc["temperature_c"] = rng.choice([999.9, -273.15, 1.0e6])
    elif kind == "bad_sensor_id":
        doc["sensor_id"] = rng.choice(["", "SENSOR_7", "sensor-7", 7])
    elif kind == "bad_event_id":
        doc["event_id"] = rng.choice(["", "12345", "not-a-uuid", str(doc["event_id"]).upper()])
    elif kind == "key_mismatch":
        number = int(str(doc["sensor_id"]).rsplit("-", 1)[1])
        doc["sensor_id"] = f"sensor-{(number + 1) % 1000:03d}"
    else:
        raise ValueError(f"unknown malformed kind {kind!r}")
    return encode(doc)


def inject_faults(readings: list[SimulatedReading], config: FaultConfig) -> list[ReplayRecord]:
    if not readings:
        return []
    rng = random.Random(config.seed + _SEED_SALT)
    stream_start = readings[0].event_time
    total = len(readings)
    window_s = config.window_size.total_seconds()
    lateness_s = config.allowed_lateness.total_seconds()

    late_idx = set(rng.sample(range(total), round(total * config.late_ratio)))
    candidates = [i for i in range(total) if i not in late_idx]
    malformed_idx = set(rng.sample(candidates, round(total * config.malformed_ratio)))

    # (arrival seconds, original index, key, value, fault label)
    entries: list[tuple[float, int, str, str, str]] = []
    for index, reading in enumerate(readings):
        base = (reading.event_time - stream_start).total_seconds()
        key = str(reading.payload["sensor_id"])
        if index in late_idx:
            if rng.random() < config.very_late_share:
                delay = rng.uniform(2 * (window_s + lateness_s), 4 * (window_s + lateness_s))
                fault = "very_late"
            else:
                delay = rng.uniform(0.2 * lateness_s, 0.9 * lateness_s)
                fault = "late"
            entries.append((base + delay, index, key, encode(reading.payload), fault))
        elif index in malformed_idx:
            kind = rng.choice(MALFORMED_KINDS)
            entries.append((base, index, key, corrupt(reading.payload, kind, rng), f"malformed:{kind}"))
        else:
            entries.append((base, index, key, encode(reading.payload), "none"))

    entries.sort(key=lambda e: (e[0], e[1]))

    if config.malformed_burst > 0:
        position = rng.randrange(len(entries))
        arrival, _, key, _, _ = entries[position]
        source = readings[entries[position][1]].payload
        burst = [
            (arrival, -1, key, corrupt(source, rng.choice(("truncated_json", "not_json")), rng),
             "malformed:burst")
            for _ in range(config.malformed_burst)
        ]
        entries[position:position] = burst

    return [
        ReplayRecord(seq, round(arrival, 3), key, value, fault)
        for seq, (arrival, _, key, value, fault) in enumerate(entries)
    ]


def summarize(records: list[ReplayRecord]) -> dict[str, int]:
    """Count records per fault family: none / late / very_late / malformed."""
    counts: Counter[str] = Counter(r.fault.split(":", 1)[0] for r in records)
    counts["total"] = len(records)
    return dict(sorted(counts.items()))

