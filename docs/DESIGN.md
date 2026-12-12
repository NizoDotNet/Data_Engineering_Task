# Design document

Short answers to the four design questions. Every answer links to the file and
lines that implement it. Line numbers refer to the version of `main` this
document was committed with.

Settings used throughout: **window = 60 s, allowed lateness = 30 s** (student ID mod 3 = 1),
topic `sensor-readings` with **6 partitions**, message key = **`sensor_id`**.

---

## 1. Partition count, message key, and the ordering they guarantee

**Key: `sensor_id`.** The producer sets the Kafka key of every record to the sensor id
([src/pipeline/producer.py#L131](../src/pipeline/producer.py#L131)), and the partitioner
hashes it (`murmur2_random`, the Java-compatible hash,
[src/pipeline/kafka_io.py#L28](../src/pipeline/kafka_io.py#L28)). The windows are per
sensor, and lateness is decided per sensor. So the sensor is the unit that needs ordering,
and it is the natural key. Keying by `event_id` would scatter one sensor's readings over all
partitions and lose their order. A constant key would force everything into one partition
and remove all parallelism.

**Partitions: 6** (created explicitly by the producer,
[src/pipeline/kafka_io.py#L63-L71](../src/pipeline/kafka_io.py#L63-L71); topic
auto-creation is switched off in `docker-compose.yml`). The reasons:

* The partition count caps how many consumers of one group can work in parallel. Six
  allows scaling the consumer to 1, 2, 3 or 6 instances with an even split. The benchmark
  shows that one consumer is CPU-bound at roughly 11–15k records/s, so scaling out is the
  next step.
* 50 sensors over 6 partitions gives 8–9 sensors per partition, which is balanced enough.
  More partitions on a single broker only add overhead: files, leader elections, and
  consumer rebalance time.
* The count must not change later. With a key-based partitioner, adding partitions moves
  keys to other partitions and breaks per-key ordering for in-flight data. So it is chosen
  once with headroom.

**Guarantee.** Kafka orders records only *within a partition*. Same key → same partition
→ **all records of one sensor are delivered to the consumer in exactly the order the
producer sent them** (the replay-file order). There is **no ordering across sensors**, and
the pipeline does not need one. Two settings protect this on the producer side:

* `enable.idempotence=true` with `acks=all`
  ([src/pipeline/kafka_io.py#L21-L23](../src/pipeline/kafka_io.py#L21-L23)) means a
  retried batch can be neither duplicated nor reordered, even with 5 requests in flight.
* The consumer rejects records whose payload `sensor_id` differs from the key
  (`key_mismatch`, [src/pipeline/validation.py#L98](../src/pipeline/validation.py#L98)).
  Otherwise such a record could slip into another sensor's partition, where its order would
  not be guaranteed.

The watermark is kept **per sensor**, not per partition or globally
([src/pipeline/windowing.py#L86-L88](../src/pipeline/windowing.py#L86-L88)). It
therefore depends only on the order Kafka guarantees. How partitions interleave inside
the consumer, how many consumers run, and where a restart happens cannot change any
late/on-time decision. This is what makes the results reproducible.

---

## 2. Killed after the database write but before the offset commit

The per-batch sequence is in `PipelineConsumer._handle_batch`
([src/pipeline/consumer.py#L186-L200](../src/pipeline/consumer.py#L186-L200)):

1. `processor.process_batch(raw)`: pure logic, no I/O.
2. `self.sink.write_batch(...)` ([L192](../src/pipeline/consumer.py#L192)): **one
   PostgreSQL transaction** containing the window upserts, late events, dead letters, the
   per-sensor watermarks **and the next offset of every partition**
   ([src/pipeline/sink.py#L140-L179](../src/pipeline/sink.py#L140-L180); the offset upsert
   is [L177](../src/pipeline/sink.py#L177)).
3. `self._commit_kafka(result)` ([L200](../src/pipeline/consumer.py#L200)): synchronous
   Kafka commit, run only after step 2 has returned.

**What happens if the process dies between 2 and 3.** PostgreSQL holds the batch, and
Kafka's committed offset is one batch behind. On restart the group assigns the partitions
again and `_on_assign` runs
([src/pipeline/consumer.py#L107-L128](../src/pipeline/consumer.py#L107-L128)). It
reloads offsets, watermarks and open windows from PostgreSQL
(`sink.load_state`, [src/pipeline/sink.py#L91-L119](../src/pipeline/sink.py#L91-L120)) and
**seeks to the offset stored in the database**, not the one committed in Kafka:

```python
tp.offset = stored if stored is not None else OFFSET_BEGINNING   # consumer.py line 124
```

That is the line that makes the failure safe. Because the stored offset and the stored
results come from the same transaction, the consumer resumes exactly at the first record
whose effect is *not* yet in the database. Nothing is applied twice and nothing is
skipped. As a second guard, `StreamProcessor` drops any record below the stored offset
that is delivered anyway
([src/pipeline/processor.py#L113-L117](../src/pipeline/processor.py#L113-L117)).

Even the duplicate write itself would be harmless, because every statement is idempotent
([src/pipeline/sink.py#L31-L71](../src/pipeline/sink.py#L31-L71)):

* windows are upserted keyed by `(sensor_id, window_start)` with **absolute** count, sum
  and average (`SET event_count = EXCLUDED.event_count`, never `count + n`);
* late events and dead letters are inserted `ON CONFLICT (topic, partition, offset) DO NOTHING`;
* offsets and watermarks only move forward (`GREATEST`).

The same property makes `write_batch` safe to **retry** after a lost connection, even
when the lost connection hid a successful `COMMIT`
([src/pipeline/sink.py#L122-L138](../src/pipeline/sink.py#L122-L138)).

**What it protects against:** a crash, `kill -9`, OOM kill, or container restart at any
point, and in particular in the window between the database commit and the Kafka commit.
Results never contain a record twice (no double counting), and no record is lost. It also
covers a failed Kafka commit, which is only logged
([L208-L214](../src/pipeline/consumer.py#L208-L214)) because the database offset is
authoritative.

**Demonstrated, not just argued.** `CRASH_AFTER_BATCHES=n` makes the consumer call
`os._exit(137)` exactly between steps 2 and 3
([src/pipeline/consumer.py#L216-L222](../src/pipeline/consumer.py#L216-L222)).
`scripts/crash_test.py` crashes the consumer three times this way, lets it finish, and runs
the Pandas verification. It then wipes the tables, reprocesses everything without a crash,
and compares SHA-256 fingerprints of all result tables. Output of a run:

```text
after crash: database offsets cover 6000 records, Kafka committed offsets 5500 -> the last batch is in PostgreSQL but Kafka does not know it
...
fingerprint with crashes : a84002e45d6e637320e73b1d54d783d5f24d8a141236deca1c7a687dc4c8e341
fingerprint clean rerun  : a84002e45d6e637320e73b1d54d783d5f24d8a141236deca1c7a687dc4c8e341
CRASH TEST PASSED: identical tables after crashes, restarts and a full reprocess
```

The same scenario is unit-tested without Kafka in
`tests/test_processor.py::test_crash_and_restore_gives_identical_results`.

---

## 3. When is a window closed, and what happens to an event after that?

The rule is implemented in `TumblingWindowAggregator`
([src/pipeline/windowing.py](../src/pipeline/windowing.py)), which is pure Python with no
Kafka or database code:

* **Window assignment:** `[floor(t / 60 s) * 60 s, +60 s)`, aligned to the Unix epoch, so
  window boundaries are identical in every run
  ([L36-L45](../src/pipeline/windowing.py#L36-L45)).
* **Watermark** (event time, per sensor): `max(event_time accepted for this sensor) − 30 s`
  ([L86-L88](../src/pipeline/windowing.py#L86-L88)). Wall-clock time plays no part, so a
  fast replay and a slow replay decide identically.
* **Closed:** a window `[start, end)` is closed as soon as `watermark >= end`, i.e. once
  the sensor has produced an event at least `end + 30 s`
  ([L128-L136](../src/pipeline/windowing.py#L128-L136)). Right after every accepted
  event, the processor pops the windows that closed and writes them with
  `is_closed = true` ([src/pipeline/processor.py#L156-L160](../src/pipeline/processor.py#L156-L160)).
  Open windows are also written (with `is_closed = false`) on every batch, so the table
  always shows the current state and a restart can reload them.

**An event that arrives in time but out of order**, for example the reading from 10:00:50
arriving after 10:01:15, still finds its window open and updates it (count, sum and
average are rewritten).

**An event that arrives after its window has closed** is rejected by `add()`
([src/pipeline/windowing.py#L113-L114](../src/pipeline/windowing.py#L113-L115)). It does
not change any aggregate and does not move the watermark. The processor writes it to the
**`late_events`** table together with the window it belonged to and the watermark it was
judged against ([src/pipeline/processor.py#L140-L153](../src/pipeline/processor.py#L140-L153)).
It is neither discarded nor mixed into `window_aggregates`.

A consequence: a sensor's last window stays `is_closed = false` until that sensor sends a
newer event. At the end of the finite replay, about one window per sensor is therefore
still open (52 of 6,002). Its count is final because no more data exists. The Pandas
verifier expects exactly this (see the README). An idle timeout based on wall-clock time
could close such windows, but it would make results depend on timing, so I did not add one.

With the default fault settings, 6 % of events (2,160) are delayed. 1,069 are delayed by
6–27 s, which is always inside the allowance, and all of them are accepted. 1,091 are
delayed by 180–360 s, and 1,082 of those arrive after their window closed. The other 9
are among their sensor's final readings, so no newer reading closes their window first.
The 1,082 events in `late_events` are exactly the events the independent Pandas
recomputation also classifies as late
([scripts/verify.py#L105-L118](../scripts/verify.py#L105-L118)).

---

## 4. Delivery guarantee, and how to strengthen it

**Kafka → consumer: at-least-once.** Offsets are committed manually and only after the
database transaction, so a record can be *read* more than once (after a crash or a
rebalance), but it can never be lost.

**Effect on the result tables: exactly-once (effectively-once).** Each record's effect
lands in PostgreSQL exactly once, because:

1. results and offsets are committed **atomically in one transaction** (question 2),
2. the consumer resumes from the **database** offset, and records below it are skipped,
3. all writes are **idempotent** upserts or inserts keyed by window+sensor or by
   topic/partition/offset.

**Producer → Kafka: no duplicates from retries** (idempotent producer, `acks=all`), and
the producer refuses to replay into a topic that already holds records
([src/pipeline/producer.py#L107-L113](../src/pipeline/producer.py#L107-L113)), so a
`docker compose up` after a restart does not duplicate the stream.

**Remaining gaps and what I would change:**

| Gap | Change to strengthen it |
|---|---|
| If the same reading is published twice at *different offsets* (e.g. someone forces a second replay, or a real upstream retries), it is counted twice. Exactly-once is per Kafka record, not per `event_id`. | Deduplicate by `event_id`: keep the ids of the events in each open window (bounded state, since a window is never reopened after closing) and persist them with the window, or add a `processed_events(event_id PRIMARY KEY)` table written in the same transaction. |
| A crash in the middle of a producer replay leaves a partial stream, and re-running it duplicates the prefix. | Use transactional producer writes (`transactional.id`, one transaction per chunk) and store the last replayed `seq` in a checkpoint, so a restart continues exactly where it stopped. The consumer already reads with `isolation.level=read_committed`. |
| Single broker with replication factor 1: losing the Kafka volume loses unconsumed data. | 3 brokers, `replication.factor=3`, `min.insync.replicas=2` (together with the existing `acks=all`). |
| The topic can be deleted and recreated while PostgreSQL keeps its state. | Already detected: the consumer refuses to start if the stored offset is beyond the end of the topic ([src/pipeline/consumer.py#L114-L119](../src/pipeline/consumer.py#L114-L119)). A stronger fix would store the topic's id together with the offsets. |
| Downstream readers can see windows with `is_closed = false` that will still change. | Readers that need final values filter on `is_closed`. Alternatively, publish only closed windows to a separate table or topic. |
