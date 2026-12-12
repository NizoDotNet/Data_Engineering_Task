# Streaming sensor pipeline: Kafka → windowed aggregation → PostgreSQL

Individual Project 2 (Data Engineering).

| | |
|---|---|
| **Full name** | _TODO: your full name_ |
| **Student ID** | _TODO: your student ID_ (ID mod 3 = **1**) |
| **Window size** | **60 seconds** (tumbling, per sensor) |
| **Allowed lateness** | **30 seconds** (event time) |

A seeded simulator produces temperature readings and injects faults. The producer
saves them to a replay file and replays it into Kafka. A Python consumer validates
each record, builds tumbling windows with its own event-time watermark, and writes
the results to PostgreSQL through an idempotent, transactional sink. A Pandas
script checks the database against the replay file without using any pipeline code.

```mermaid
flowchart LR
    S[simulator + fault injection<br/>seeded] -->|data/replay.jsonl| P[producer<br/>replay at N× speed]
    P -->|key = sensor_id<br/>6 partitions| K[(Kafka<br/>sensor-readings)]
    K --> C[consumer<br/>validate → window → watermark]
    C -->|1 transaction per batch| DB[(PostgreSQL)]
    C -. offset commit<br/>after DB commit .-> K
    DB --- T1[window_aggregates]
    DB --- T2[late_events]
    DB --- T3[dead_letters]
    DB --- T4[consumer_offsets<br/>entity_watermarks]
    F[data/replay.jsonl] --> V[verify.py<br/>Pandas recomputation]
    DB --> V
```

The design questions (partitioning, crash safety, window closing, delivery guarantee)
are answered with code references in **[docs/DESIGN.md](docs/DESIGN.md)**.

---

## Quick start

Requirements: Docker with Compose v2. Nothing else is needed on the host.

```bash
cp .env.example .env          # then set your own POSTGRES_PASSWORD in .env
docker compose up             # postgres, kafka, migrate, producer, consumer
```

At the default speed (`REPLAY_SPEED=60`, one hour of event time per minute), the
2-hour stream takes about 2 minutes. The producer exits when it is done, and the
consumer keeps running. In a second terminal:

```bash
docker compose run --rm verify             # waits for the consumer, then compares with Pandas
```

Expected output (default seed):

```text
replay file data/replay.jsonl: 36040 records | expected: 34378 on-time events in 6002 windows, 1082 late, 580 invalid (window 60s, lateness 30s)
consumer offsets cover 36040 records
postgres: 6002 windows (5950 closed, 52 still open), dead letters by reason: {'invalid_json': 126, 'invalid_value': 107, ...}
fingerprint: a84002e45d6e637320e73b1d54d783d5f24d8a141236deca1c7a687dc4c8e341
VERIFICATION PASSED: PostgreSQL matches the Pandas recomputation exactly
```

Other commands:

| Command | What it does |
|---|---|
| `REPLAY_SPEED=0 docker compose up` | replay as fast as possible |
| `python scripts/crash_test.py --yes` | kill-and-restart test (host Python, stdlib only; **runs `docker compose down -v`**) |
| `docker compose run --rm benchmark` | throughput measurement (separate topic and database) |
| `docker compose exec postgres psql -U pipeline -d pipeline` | inspect the tables |
| `docker compose down -v` | stop and delete all data (Kafka and PostgreSQL volumes) |

Running `docker compose up` again on an existing stack is safe. The producer sees
that the topic already holds records and does not replay a second time (unless
`FORCE_REPLAY=true`). The consumer resumes from its stored offsets.

---

## Event source

**Source:** a simulator I wrote ([src/pipeline/simulator.py](src/pipeline/simulator.py)).
It models indoor temperature sensors. Each of the `SIM_SENSORS=50` sensors reports
about every `SIM_INTERVAL_SECONDS=10` s (±0.4 s jitter) for `SIM_DURATION_MINUTES=120`,
starting at `2026-01-01T00:00:00Z`. The value is a per-sensor baseline (15–30 °C), plus a
slow sine wave (1–5 °C amplitude, 1 h period), plus Gaussian noise (σ = 0.3 °C). This
gives 36,000 valid readings. All randomness, including the UUIDs, comes from
`random.Random(SEED)`, so the stream is fully reproducible and needs no network access.

One event (one Kafka record value, UTF-8 JSON):

```json
{"event_id":"972a8469-1641-4f82-8b9d-2434e465e150","event_time":"2026-01-01T00:00:02.529Z","sensor_id":"sensor-000","temperature_c":24.56}
```

| Field | Type | Meaning |
|---|---|---|
| `event_id` | UUID string | unique identifier of the reading |
| `event_time` | ISO-8601 with timezone (UTC, ms) | when the sensor measured. **All windowing uses this.** |
| `sensor_id` | `sensor-NNN` | entity id; also the Kafka message key |
| `temperature_c` | number | the numeric field that is aggregated (°C) |

### Replay file

`python -m pipeline.producer generate` writes `data/replay.jsonl`, one Kafka record per
line, **in arrival order** (after fault injection):

```json
{"seq":0,"arrival_offset_s":0.0,"key":"sensor-000","value":"{\"event_id\":...}","fault":"none"}
```

`value` is the exact string sent to Kafka, so malformed payloads are stored verbatim.
`arrival_offset_s` drives the pacing: a record is sent at `arrival_offset_s / REPLAY_SPEED`
seconds after the start, so `REPLAY_SPEED=60` replays one hour per minute and
`REPLAY_SPEED=0` sends as fast as possible. Pacing changes only *when* records are sent,
never their order. `fault` is a ground-truth label for analysis. The consumer and the
verifier both ignore it. A `replay.jsonl.meta.json` file stores the generation settings
and a SHA-256 hash, so the file is regenerated automatically when a setting changes and
reused otherwise. `docker compose up` (`producer run`) does generate + replay.

### Kafka topic

`sensor-readings`, **6 partitions**, **key = `sensor_id`**, idempotent producer with
`acks=all`. Same key → same partition → per-sensor order is preserved end to end.
The full justification is in [DESIGN.md §1](docs/DESIGN.md#1-partition-count-message-key-and-the-ordering-they-guarantee).

---

## Fault injection

[src/pipeline/faults.py](src/pipeline/faults.py) uses its own `random.Random` derived
from `SEED`. **The same seed always produces a byte-identical replay file** (this is
unit-tested).

| Setting (`.env`) | Default | Effect |
|---|---|---|
| `LATE_RATIO` | `0.06` | share of events that are delayed (arrive out of order) |
| `VERY_LATE_SHARE` | `0.5` | share of the delayed events that are delayed past the allowance |
| `MALFORMED_RATIO` | `0.015` | share of events whose payload is corrupted |
| `MALFORMED_BURST` | `40` | consecutive garbage messages on one key, at a random position |

* **late** (within the allowance): delay `0.2–0.9 × lateness` (6–27 s). They arrive
  out of order and must still update their window.
* **very late**: delay `2–4 × (window + lateness)` (180–360 s). They arrive after their
  window has closed (unless no newer reading of that sensor follows) and must end up in
  `late_events`.
* **malformed**, 12 kinds: truncated JSON, non-JSON text, empty payload, missing field,
  wrong type, `NaN`, bad timestamp, timestamp without timezone, out-of-range value, bad
  sensor id, bad event id, and a payload `sensor_id` that does not match the key.

Default stream (seed 42): 36,040 records, of which **2,160 delayed (6.0 %)**: 1,069 within
the allowance, all of them accepted, and 1,091 very late. Of the very late ones,
**1,082 (3.0 % of all records) arrive after their window closed** and land in
`late_events`. The other 9 are among their sensor's last readings, so no newer reading
arrives to push the watermark past their window. There are **580 malformed (1.6 %)**:
540 single corruptions and a burst of 40.

---

## Validation rules

Implemented in [src/pipeline/validation.py](src/pipeline/validation.py) and checked in
this order. The first failing rule becomes `error_reason` in `dead_letters`, with a
human-readable `error_detail` and the raw payload. Nothing is silently dropped: every
record ends up in exactly one of `window_aggregates` (counted), `late_events` or
`dead_letters`. The verifier checks that the three add up to the number of records in
the file.

| # | Rule | `error_reason` |
|---|---|---|
| 1 | value present and non-empty | `empty_payload` |
| 2 | at most 10,000 bytes | `payload_too_large` |
| 3 | valid UTF-8 | `invalid_encoding` |
| 4 | valid JSON | `invalid_json` |
| 5 | top level is an object | `not_an_object` |
| 6 | `event_id`, `event_time`, `sensor_id`, `temperature_c` present and not `null` | `missing_field` |
| 7 | `event_id` is a lowercase UUID | `invalid_event_id` |
| 8 | `sensor_id` matches `sensor-NNN` | `invalid_sensor_id` |
| 9 | `event_time` is ISO-8601 **with timezone** and a real date | `invalid_timestamp` |
| 10 | `temperature_c` is a finite number (not bool/string/NaN) | `invalid_value` |
| 11 | `-50 ≤ temperature_c ≤ 150` | `value_out_of_range` |
| 12 | Kafka key equals `sensor_id` (protects the ordering guarantee) | `key_mismatch` |

A burst of malformed messages costs one row per message and nothing else. The consumer
never stops on bad input, and invalid records never reach the windowing state (unit test
`test_burst_of_malformed_messages_does_not_disturb_results`, plus the 40-message burst in
every run).

---

## Windows, watermark and late data

| | |
|---|---|
| Window | tumbling, **60 s**, per sensor, aligned to the Unix epoch: `[floor(t/60s)·60s, +60s)` |
| Aggregates | `event_count`, `value_sum`, `value_avg` of `temperature_c` |
| Watermark | per sensor: `max(accepted event_time) − 30 s` |
| Window closes | when `watermark ≥ window_end` |
| Event for an open window (even out of order) | updates the window |
| Event for a closed window | goes to `late_events`, never into `window_aggregates` |

The logic lives in [src/pipeline/windowing.py](src/pipeline/windowing.py) and
[src/pipeline/processor.py](src/pipeline/processor.py). Both are pure Python with no
Kafka or database imports, and they are unit-tested in isolation. No stream-processing
library is used. Windows are written on every batch with their current values and an
`is_closed` flag. At the end of a finite replay, each sensor's last window or two stay
`is_closed = false` (52 of 6,002) because no newer event exists to move the watermark.
Their counts are final anyway. Details are in
[DESIGN.md §3](docs/DESIGN.md#3-when-is-a-window-closed-and-what-happens-to-an-event-after-that).

To use other parameters (e.g. ID mod 3 = 0 → 30 s / 10 s, or 2 → 120 s / 60 s), change
`WINDOW_SIZE_SECONDS` and `ALLOWED_LATENESS_SECONDS` in `.env`. The producer, consumer,
verifier and fault injection all read the same values.

---

## Table definitions

Created by [migrations/001_initial_schema.sql](migrations/001_initial_schema.sql). The
one-shot `migrate` service applies it through a small migration runner
([src/pipeline/migrate.py](src/pipeline/migrate.py)) that records applied files in
`schema_migrations`. No table has a wall-clock column, so reprocessing the same records
gives byte-identical tables.

**`window_aggregates`**: the results, one row per sensor and window.

| column | type | |
|---|---|---|
| `sensor_id` | TEXT | PK part 1 |
| `window_start` | TIMESTAMPTZ | PK part 2 |
| `window_end` | TIMESTAMPTZ | `window_start + 60 s` |
| `event_count` | INTEGER | on-time events in the window (> 0) |
| `value_sum` | DOUBLE PRECISION | sum of `temperature_c` |
| `value_avg` | DOUBLE PRECISION | `value_sum / event_count` |
| `is_closed` | BOOLEAN | watermark has passed `window_end` (final) |

**`late_events`**: valid events that arrived after their window closed. PK
`(kafka_topic, kafka_partition, kafka_offset)`. Columns: `event_id`, `sensor_id`,
`event_time`, `temperature_c`, `window_start`, `window_end`, and `watermark` (the
watermark the event was rejected against).

**`dead_letters`**: invalid records. PK `(kafka_topic, kafka_partition, kafka_offset)`.
Columns: `message_key`, `raw_payload`, `error_reason`, `error_detail`.

**`consumer_offsets`** `(topic, kafka_partition) → next_offset` and
**`entity_watermarks`** `sensor_id → (kafka_partition, max_event_time)`: the consumer's
position and watermark state. They are written in the **same transaction** as the
results, and the consumer restores itself from them after a restart.

---

## Delivery approach (safe sink)

For each batch of up to `CONSUMER_BATCH_SIZE=500` records:

1. validate, window and classify the records in memory (pure function → `BatchResult`);
2. write **one PostgreSQL transaction**: window upserts keyed by `(sensor_id, window_start)`
   with absolute values, `late_events` and `dead_letters` inserts with
   `ON CONFLICT (topic, partition, offset) DO NOTHING`, watermarks, and the **next offset
   of each partition**;
3. only then commit the Kafka offsets (synchronously).

After a restart or rebalance, the consumer loads offsets, watermarks and open windows
from PostgreSQL and **seeks to the offset stored in the database**. A crash between steps
2 and 3 therefore neither loses nor double-counts anything. All writes are idempotent, so
retrying a write after a dropped connection is also safe.

**Guarantee:** at-least-once delivery from Kafka, with **exactly-once effect on the
result tables**. The idempotent producer avoids duplicates on the way in. Details, the
exact lines, and what would make it stronger are in
[DESIGN.md §2 and §4](docs/DESIGN.md#2-killed-after-the-database-write-but-before-the-offset-commit).

**Proof:** `python scripts/crash_test.py --yes` (also run in CI) crashes the consumer
three times exactly between the database commit and the Kafka commit, restarts it,
verifies the result with Pandas, then reprocesses everything from scratch. Both runs
produce the same SHA-256 fingerprint of all result tables.

---

## Verification

[scripts/verify.py](scripts/verify.py) does **not** import the pipeline package. It
reads `data/replay.jsonl` with Pandas, re-implements the validation rules, the window
assignment (`dt.floor`) and the lateness rule (per-sensor running `cummax` of event time
in arrival order), and compares the result with PostgreSQL:

1. `window_aggregates`: identical set of (sensor, window) keys, identical counts,
   averages equal within 1e-9, identical `is_closed` flags;
2. `late_events`: exactly the expected set of `event_id`s;
3. `dead_letters`: exactly the invalid records, compared as a multiset of (key, payload);
4. accounting: counted + late + dead letters = records in the file.

It exits non-zero on any difference and prints a fingerprint of the result tables. A
unit test (`tests/test_verify_crosscheck.py`) also runs the verifier's Pandas logic
against the streaming logic for all three window/lateness settings from the assignment.

---

## Measurements

Measured with `docker compose run --rm benchmark`
([scripts/benchmark.py](scripts/benchmark.py)) on Docker Desktop (WSL 2) on my Windows 11
machine. The benchmark uses 216,040 records (200 sensors × 3 h, same fault mix), preloaded
into a fresh topic, with an empty database per run. Throughput = records ÷ time from the
first poll to the last commit. Results are saved to `data/benchmark.json`.

| Stage | Throughput |
|---|---|
| Producer (`produce` + `flush`, lz4, idempotent) | ~335,000 records/s |
| Processing only (validation + windowing in memory, no I/O) | ~28,000 records/s |
| **End-to-end, batch 100** | **~5,000 records/s** (DB write 66 %, process 18 %, Kafka commit 9 %) |
| **End-to-end, batch 500 (default)** | **~11,100 records/s** (DB write 48 %, process 37 %, Kafka commit 4 %) |
| **End-to-end, batch 2000** | **~15,300 records/s** (process 48 %, DB write 34 %, Kafka commit 1 %) |

**What limits it:**

* **Small batches are limited by per-transaction costs.** Each batch pays one PostgreSQL
  commit (WAL flush), the statement round trips, and one synchronous Kafka offset commit.
  With 100-record batches, two thirds of the time goes to the database write.
* **Large batches are limited by single-threaded Python.** Once the commit costs are
  spread over enough records, the consumer's CPU work dominates: `json.loads`, the
  validation regexes, `datetime.fromisoformat`, and the window dictionary updates, all on
  one core because of the GIL. The in-memory ceiling is about 28k records/s. The window
  upserts also grow with the batch, since every touched window is rewritten.
* **Kafka is not the bottleneck.** Producing is more than 20× faster than consuming.

Larger batches trade latency (results appear later, and more is reprocessed after a
crash) for throughput. To go further I would run up to 6 consumer instances (one per
partition, which the per-sensor state already supports), use `COPY` into a staging table
instead of `executemany`, and use a faster JSON parser (`orjson`). The default replay
(36,040 records over 2 minutes ≈ 300 records/s) uses about 3 % of the capacity.

---

## Tests and CI

```bash
pip install -r requirements.txt -r requirements-dev.txt
pytest            # 98 unit tests, no Kafka or PostgreSQL needed
ruff check .
```

| Test file | Covers |
|---|---|
| `tests/test_windowing.py` | window boundaries, watermark, exact closing point, late rejection, per-sensor independence, restore |
| `tests/test_validation.py` | every validation rule and reason |
| `tests/test_processor.py` | routing to results/late/dead letters, malformed burst, redelivery skip, crash-and-restore gives identical results |
| `tests/test_faults.py` | determinism of simulator and fault injection, ≥5 % late, ≥1 % malformed, very-late events really miss the allowance |
| `tests/test_replay_and_config.py` | replay file round trip, pacing, configuration, healthcheck |
| `tests/test_verify_crosscheck.py` | Pandas verifier and streaming logic agree for 30/10, 60/30 and 120/60 |

[.github/workflows/ci.yml](.github/workflows/ci.yml) runs on every pull request and on
pushes to `main`. It runs `ruff` and the unit tests, then an end-to-end job: `docker
compose up`, `verify`, and the crash test.

## Operations

* **Healthchecks:** PostgreSQL uses `pg_isready`, and Kafka uses
  `kafka-broker-api-versions.sh`. The producer and consumer write a heartbeat file on
  every loop iteration, and `python -m pipeline.health` fails if it is older than 30 s.
  Start-up order uses `depends_on: condition: service_healthy` and
  `service_completed_successfully` (for migrations).
* **Volumes:** PostgreSQL data lives in the named volume `pgdata`, and Kafka data in
  `kafka-data`. They are kept together on purpose. If the topic is recreated while the
  database keeps its offsets, the consumer refuses to start instead of producing wrong
  results.
* **Secrets:** credentials come only from `.env`, which is git-ignored.
  `POSTGRES_PASSWORD` has no default anywhere in the code, and Compose stops with an error
  if it is missing. `.env.example` contains only a placeholder.

## Repository layout

```text
src/pipeline/
  config.py        settings from environment variables
  models.py        data classes shared by logic and adapters
  simulator.py     seeded sensor simulator                    (pure)
  faults.py        seeded fault injection                     (pure)
  replay_file.py   replay file I/O and pacing                 (pure)
  validation.py    validation rules                           (pure)
  windowing.py     tumbling windows + watermark               (pure)
  processor.py     batch → BatchResult, offsets, restore      (pure)
  kafka_io.py      Kafka client configuration, topic setup
  producer.py      CLI: generate / replay / run
  consumer.py      consumer loop, rebalance callbacks, commit order
  sink.py          PostgreSQL transaction per batch, state loading
  db.py, migrate.py, health.py
migrations/        SQL migrations
scripts/           verify.py, crash_test.py, benchmark.py, reset_state.py
tests/             pytest unit tests
docs/DESIGN.md     design questions with code references
```

## Git workflow

Work happens on feature branches (`feature/...`, `ci/...`, `docs/...`) with
[Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`, `test:`,
`build:`, `ci:`, `docs:`, `chore:`). Each branch is merged into `main` through a pull
request with a merge commit, and the history of `main` is never rewritten.
