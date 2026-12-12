#!/usr/bin/env python
"""Independent end-to-end verification with Pandas.

Recomputes, *from the replay file only*, what the pipeline must have produced
and compares it with PostgreSQL. It deliberately does not import the
``pipeline`` package: validation, window assignment and the lateness rule are
re-implemented here with Pandas, so a bug in the pipeline cannot hide itself.

Checks
  1. window_aggregates: same (sensor, window) keys, identical counts, same averages
     (|diff| <= 1e-9), and the same is_closed flags.
  2. late_events: exactly the valid events that arrived after their window closed.
  3. dead_letters: exactly the invalid messages (compared as (key, payload) multisets).
  4. accounting: on-time + late + dead letters == number of records in the file.

Prints a SHA-256 fingerprint of the three result tables; two runs over the same
records (e.g. with and without a consumer crash) must print the same fingerprint.

Usage: python scripts/verify.py [--file data/replay.jsonl] [--wait] [--timeout 600]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import sys
import time
from collections import Counter
from pathlib import Path

import pandas as pd

UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
SENSOR_RE = re.compile(r"sensor-[0-9]{3}")
TS_RE = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})")
REQUIRED = ("event_id", "event_time", "sensor_id", "temperature_c")
TEMP_MIN, TEMP_MAX = -50.0, 150.0
MAX_BYTES = 10_000


# --------------------------------------------------------------------------
# Expected results, computed from the replay file
# --------------------------------------------------------------------------
def load_replay(path: Path) -> pd.DataFrame:
    with path.open(encoding="utf-8") as handle:
        rows = [json.loads(line) for line in handle if line.strip()]
    df = pd.DataFrame.from_records(rows, columns=["seq", "arrival_offset_s", "key", "value", "fault"])
    return df.sort_values("seq", kind="stable").reset_index(drop=True)


def _check_row(key: str, value: str) -> dict:
    """Field-level checks that need Python objects (JSON parsing, types)."""
    bad = {"valid": False}
    raw = value.encode("utf-8")
    if not raw or len(raw) > MAX_BYTES:
        return bad
    try:
        doc = json.loads(value)
    except (ValueError, RecursionError):
        return bad
    if not isinstance(doc, dict) or any(doc.get(f) is None for f in REQUIRED):
        return bad
    eid, ts, sid, temp = (doc[f] for f in REQUIRED)
    if not (isinstance(eid, str) and UUID_RE.fullmatch(eid)):
        return bad
    if not (isinstance(sid, str) and SENSOR_RE.fullmatch(sid)):
        return bad
    if not (isinstance(ts, str) and TS_RE.fullmatch(ts)):
        return bad
    if isinstance(temp, bool) or not isinstance(temp, int | float):
        return bad
    try:
        temp = float(temp)
    except OverflowError:
        return bad
    if not math.isfinite(temp) or not TEMP_MIN <= temp <= TEMP_MAX:
        return bad
    if key != sid:
        return bad
    return {"valid": True, "event_id": eid, "sensor_id": sid, "event_time_raw": ts,
            "temperature_c": temp}


def expected_results(replay: pd.DataFrame, window_s: int, lateness_s: int) -> dict[str, pd.DataFrame]:
    checked = pd.DataFrame.from_records(
        [_check_row(k, v) for k, v in zip(replay["key"], replay["value"], strict=True)],
        index=replay.index,
    )
    df = replay.join(checked)
    df["valid"] = df["valid"].astype(bool)
    # Calendar check (e.g. month 13) is done by Pandas' own ISO-8601 parser.
    df["event_time"] = pd.to_datetime(df["event_time_raw"].where(df["valid"]),
                                      format="ISO8601", utc=True, errors="coerce")
    df.loc[df["event_time"].isna(), "valid"] = False

    invalid = df.loc[~df["valid"], ["seq", "key", "value"]]
    events = df.loc[df["valid"]].copy()

    window = pd.to_timedelta(int(window_s), unit="s")
    lateness = pd.to_timedelta(int(lateness_s), unit="s")
    events["window_start"] = events["event_time"].dt.floor(window)
    events["window_end"] = events["window_start"] + window

    # Lateness rule, re-implemented with vectorised Pandas: per sensor, in arrival
    # order, the watermark is (max event time of the *accepted* events so far) -
    # lateness. Rejected events never move the watermark, but a rejected event is
    # always older than the current maximum, so a running max over all valid
    # events of the sensor gives the same watermark.
    events = events.sort_values("seq", kind="stable")
    events["max_before"] = events.groupby("sensor_id")["event_time"].transform(
        lambda s: s.cummax().shift(1)
    )
    events["is_late"] = events["window_end"] <= (events["max_before"] - lateness)
    events["is_late"] = events["is_late"].fillna(False).astype(bool)

    on_time = events.loc[~events["is_late"]]
    windows = (
        on_time.groupby(["sensor_id", "window_start"])
        .agg(event_count=("event_id", "size"), value_avg=("temperature_c", "mean"),
             window_end=("window_end", "first"))
        .reset_index()
    )
    final_watermark = events.groupby("sensor_id")["event_time"].max() - lateness
    windows["is_closed"] = windows["window_end"] <= windows["sensor_id"].map(final_watermark)

    return {"windows": windows, "late": events.loc[events["is_late"]], "invalid": invalid,
            "on_time": on_time}


# --------------------------------------------------------------------------
# Actual results, read from PostgreSQL
# --------------------------------------------------------------------------
def connect():
    import psycopg  # imported lazily so the pure functions above need no driver

    return psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ.get("POSTGRES_DB", "pipeline"),
        user=os.environ.get("POSTGRES_USER", "pipeline"),
        password=os.environ["POSTGRES_PASSWORD"],
        options="-c timezone=UTC",
    )


def query_df(conn, sql: str, columns: list[str]) -> pd.DataFrame:
    return pd.DataFrame(conn.execute(sql).fetchall(), columns=columns)


def wait_until_drained(conn, topic: str, expected: int, timeout_s: float) -> int:
    """Wait until the consumer has stored offsets covering every record of the file."""
    deadline = time.monotonic() + timeout_s
    consumed = -1
    while True:
        row = conn.execute(
            "SELECT COALESCE(SUM(next_offset), 0) FROM consumer_offsets WHERE topic = %s", (topic,)
        ).fetchone()
        consumed = int(row[0])
        if consumed >= expected:
            return consumed
        if time.monotonic() > deadline:
            return consumed
        print(f"waiting for consumer: {consumed}/{expected} records processed", flush=True)
        time.sleep(5)


def fingerprint(conn) -> str:
    digest = hashlib.sha256()
    for sql in (
        "SELECT sensor_id, window_start, window_end, event_count, value_sum, value_avg, is_closed"
        " FROM window_aggregates ORDER BY sensor_id, window_start",
        "SELECT kafka_topic, kafka_partition, kafka_offset, event_id, sensor_id, event_time,"
        " temperature_c, window_start, window_end, watermark FROM late_events"
        " ORDER BY kafka_topic, kafka_partition, kafka_offset",
        "SELECT kafka_topic, kafka_partition, kafka_offset, message_key, raw_payload, error_reason,"
        " error_detail FROM dead_letters ORDER BY kafka_topic, kafka_partition, kafka_offset",
    ):
        for row in conn.execute(sql):
            digest.update(repr(row).encode("utf-8"))
        digest.update(b"|")
    return digest.hexdigest()


# --------------------------------------------------------------------------
def compare(expected: dict[str, pd.DataFrame], conn, total: int) -> list[str]:
    errors: list[str] = []

    actual_windows = query_df(
        conn,
        "SELECT sensor_id, window_start, event_count, value_avg, is_closed FROM window_aggregates",
        ["sensor_id", "window_start", "event_count", "value_avg", "is_closed"],
    )
    if not actual_windows.empty:
        actual_windows["window_start"] = pd.to_datetime(actual_windows["window_start"], utc=True)
    exp = expected["windows"]
    merged = exp.merge(actual_windows, on=["sensor_id", "window_start"], how="outer",
                       suffixes=("_exp", "_db"), indicator=True)
    missing = merged[merged["_merge"] == "left_only"]
    extra = merged[merged["_merge"] == "right_only"]
    both = merged[merged["_merge"] == "both"]
    count_diff = both[both["event_count_exp"] != both["event_count_db"]]
    avg_diff = both[(both["value_avg_exp"] - both["value_avg_db"]).abs() > 1e-9]
    closed_diff = both[both["is_closed_exp"].astype(bool) != both["is_closed_db"].astype(bool)]
    for label, frame in (("missing in PostgreSQL", missing), ("unexpected in PostgreSQL", extra),
                         ("count mismatch", count_diff), ("average mismatch", avg_diff),
                         ("is_closed mismatch", closed_diff)):
        if len(frame):
            errors.append(f"windows {label}: {len(frame)}\n{frame.head(5).to_string()}")

    late_db = {r[0] for r in conn.execute("SELECT event_id FROM late_events")}
    late_exp = set(expected["late"]["event_id"])
    if late_db != late_exp:
        errors.append(f"late events differ: {len(late_exp - late_db)} missing, "
                      f"{len(late_db - late_exp)} unexpected")

    dead_db = Counter(conn.execute("SELECT message_key, raw_payload FROM dead_letters").fetchall())
    dead_exp = Counter(zip(expected["invalid"]["key"], expected["invalid"]["value"], strict=True))
    if dead_db != dead_exp:
        errors.append(f"dead letters differ: {sum((dead_exp - dead_db).values())} missing, "
                      f"{sum((dead_db - dead_exp).values())} unexpected")

    counted = int(actual_windows["event_count"].sum()) if len(actual_windows) else 0
    accounted = counted + len(late_db) + sum(dead_db.values())
    if accounted != total:
        errors.append(f"accounting: windows {counted} + late {len(late_db)} + dead "
                      f"{sum(dead_db.values())} = {accounted}, file has {total} records")
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--file", default=os.environ.get("REPLAY_FILE", "data/replay.jsonl"))
    parser.add_argument("--window", type=int, default=int(os.environ.get("WINDOW_SIZE_SECONDS", 60)))
    parser.add_argument("--lateness", type=int,
                        default=int(os.environ.get("ALLOWED_LATENESS_SECONDS", 30)))
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "sensor-readings"))
    parser.add_argument("--wait", action="store_true", help="wait until the consumer has caught up")
    parser.add_argument("--timeout", type=float, default=900)
    args = parser.parse_args()

    replay = load_replay(Path(args.file))
    expected = expected_results(replay, args.window, args.lateness)
    total = len(replay)
    print(f"replay file {args.file}: {total} records | expected: "
          f"{len(expected['on_time'])} on-time events in {len(expected['windows'])} windows, "
          f"{len(expected['late'])} late, {len(expected['invalid'])} invalid "
          f"(window {args.window}s, lateness {args.lateness}s)")

    with connect() as conn:
        if args.wait:
            consumed = wait_until_drained(conn, args.topic, total, args.timeout)
            print(f"consumer offsets cover {consumed} records")
        errors = compare(expected, conn, total)
        closed = conn.execute(
            "SELECT count(*) FILTER (WHERE is_closed), count(*) FROM window_aggregates"
        ).fetchone()
        reasons = conn.execute(
            "SELECT error_reason, count(*) FROM dead_letters GROUP BY 1 ORDER BY 2 DESC"
        ).fetchall()
        print(f"postgres: {closed[1]} windows ({closed[0]} closed, {closed[1] - closed[0]} still "
              f"open), dead letters by reason: {dict(reasons)}")
        print(f"fingerprint: {fingerprint(conn)}")

    if errors:
        print("VERIFICATION FAILED")
        for error in errors:
            print(" -", error)
        return 1
    print("VERIFICATION PASSED: PostgreSQL matches the Pandas recomputation exactly")
    return 0


if __name__ == "__main__":
    sys.exit(main())
