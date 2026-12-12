"""Reading and writing the replay file (JSON Lines, one Kafka record per line).

Each line holds ``seq``, ``arrival_offset_s``, ``key``, ``value`` and ``fault``.
``value`` is the exact string sent to Kafka, so malformed payloads survive the
round trip unchanged. A small ``<file>.meta.json`` next to it records the
settings that produced the file, so a stale file is regenerated automatically.
"""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable, Iterable
from pathlib import Path

from pipeline.faults import ReplayRecord


def _line(record: ReplayRecord) -> str:
    return json.dumps(
        {
            "seq": record.seq,
            "arrival_offset_s": record.arrival_offset_s,
            "key": record.key,
            "value": record.value,
            "fault": record.fault,
        },
        separators=(",", ":"),
    )


def meta_path(path: Path) -> Path:
    return path.with_name(path.name + ".meta.json")


def write_replay_file(path: Path, records: Iterable[ReplayRecord], meta: dict[str, object]) -> str:
    """Write atomically (temp file + rename) and return the file's SHA-256."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    digest = hashlib.sha256()
    with tmp.open("w", encoding="utf-8", newline="\n") as handle:
        for record in records:
            line = _line(record) + "\n"
            digest.update(line.encode("utf-8"))
            handle.write(line)
    os.replace(tmp, path)
    sha = digest.hexdigest()
    meta_path(path).write_text(
        json.dumps({**meta, "sha256": sha}, indent=2, sort_keys=True), encoding="utf-8"
    )
    return sha


def read_meta(path: Path) -> dict[str, object] | None:
    try:
        return json.loads(meta_path(path).read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return None


def read_replay_file(path: Path) -> list[ReplayRecord]:
    records: list[ReplayRecord] = []
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            if not line.strip():
                continue
            doc = json.loads(line)
            records.append(
                ReplayRecord(
                    seq=int(doc["seq"]),
                    arrival_offset_s=float(doc["arrival_offset_s"]),
                    key=str(doc["key"]),
                    value=str(doc["value"]),
                    fault=str(doc.get("fault", "none")),
                )
            )
    return records


def replay(
    records: Iterable[ReplayRecord],
    send: Callable[[ReplayRecord], None],
    speed: float,
    clock: Callable[[], float],
    sleep: Callable[[float], None],
) -> int:
    """Send records in file order, paced by ``arrival_offset_s / speed``.

    ``speed=60`` replays one hour of data per minute; ``speed=0`` sends as fast
    as possible. Pacing only changes *when* records are sent, never their order.
    """
    started = clock()
    sent = 0
    for record in records:
        if speed > 0:
            delay = started + record.arrival_offset_s / speed - clock()
            if delay > 0:
                sleep(delay)
        send(record)
        sent += 1
    return sent
