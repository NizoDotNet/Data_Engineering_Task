"""PostgreSQL sink: one transaction per batch, idempotent statements only.

Every statement in :meth:`PostgresSink.write_batch` can be executed any number
of times with the same input and leaves the same rows behind:

* window rows are upserted with *absolute* count/sum/avg (never ``count + n``),
* late events and dead letters are inserted ``ON CONFLICT DO NOTHING`` keyed by
  their Kafka coordinates (topic, partition, offset),
* watermarks and offsets only move forward (``GREATEST``).

Results and the consumer's position (offsets + watermarks) are committed in the
same transaction, so the database can never contain results without the
offsets that produced them, or the other way round.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable

import psycopg

from pipeline.config import PostgresSettings
from pipeline.db import connect
from pipeline.models import EntityState, WindowAggregate
from pipeline.processor import BatchResult, RestoredState

log = logging.getLogger(__name__)

UPSERT_WINDOW = """
INSERT INTO window_aggregates
    (sensor_id, window_start, window_end, event_count, value_sum, value_avg, is_closed)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (sensor_id, window_start) DO UPDATE SET
    window_end  = EXCLUDED.window_end,
    event_count = EXCLUDED.event_count,
    value_sum   = EXCLUDED.value_sum,
    value_avg   = EXCLUDED.value_avg,
    is_closed   = EXCLUDED.is_closed
"""

INSERT_LATE = """
INSERT INTO late_events
    (kafka_topic, kafka_partition, kafka_offset, event_id, sensor_id, event_time,
     temperature_c, window_start, window_end, watermark)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (kafka_topic, kafka_partition, kafka_offset) DO NOTHING
"""

INSERT_DEAD_LETTER = """
INSERT INTO dead_letters
    (kafka_topic, kafka_partition, kafka_offset, message_key, raw_payload, error_reason, error_detail)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (kafka_topic, kafka_partition, kafka_offset) DO NOTHING
"""

UPSERT_WATERMARK = """
INSERT INTO entity_watermarks (sensor_id, kafka_partition, max_event_time)
VALUES (%s, %s, %s)
ON CONFLICT (sensor_id) DO UPDATE SET
    kafka_partition = EXCLUDED.kafka_partition,
    max_event_time  = GREATEST(entity_watermarks.max_event_time, EXCLUDED.max_event_time)
"""

UPSERT_OFFSET = """
INSERT INTO consumer_offsets (topic, kafka_partition, next_offset)
VALUES (%s, %s, %s)
ON CONFLICT (topic, kafka_partition) DO UPDATE SET
    next_offset = GREATEST(consumer_offsets.next_offset, EXCLUDED.next_offset)
"""


class PostgresSink:
    def __init__(self, settings: PostgresSettings, max_retries: int = 5) -> None:
        self.settings = settings
        self.max_retries = max_retries
        self._conn: psycopg.Connection | None = None

    @property
    def conn(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = connect(self.settings)
        return self._conn

    def close(self) -> None:
        if self._conn is not None and not self._conn.closed:
            self._conn.close()

    # -- restart ---------------------------------------------------------
    def load_state(self, topic: str, partitions: Iterable[int]) -> RestoredState:
        parts = sorted(set(partitions))
        conn = self.conn
        offsets = dict(
            conn.execute(
                "SELECT kafka_partition, next_offset FROM consumer_offsets"
                " WHERE topic = %s AND kafka_partition = ANY(%s)",
                (topic, parts),
            ).fetchall()
        )
        entities = [
            EntityState(sensor_id, partition, max_event_time)
            for sensor_id, partition, max_event_time in conn.execute(
                "SELECT sensor_id, kafka_partition, max_event_time FROM entity_watermarks"
                " WHERE kafka_partition = ANY(%s) ORDER BY sensor_id",
                (parts,),
            ).fetchall()
        ]
        windows = [
            WindowAggregate(sensor_id, start, end, count, value_sum, False)
            for sensor_id, start, end, count, value_sum in conn.execute(
                "SELECT w.sensor_id, w.window_start, w.window_end, w.event_count, w.value_sum"
                " FROM window_aggregates w JOIN entity_watermarks e USING (sensor_id)"
                " WHERE e.kafka_partition = ANY(%s) AND NOT w.is_closed"
                " ORDER BY w.sensor_id, w.window_start",
                (parts,),
            ).fetchall()
        ]
        return RestoredState(offsets=offsets, entities=entities, open_windows=windows)

    # -- writes ----------------------------------------------------------
    def write_batch(self, topic: str, result: BatchResult) -> None:
        """Write one batch atomically, retrying on connection problems.

        Retrying is safe because every statement is idempotent: if the previous
        attempt did commit before the connection broke, repeating it changes nothing.
        """
        for attempt in range(1, self.max_retries + 1):
            try:
                self._write(topic, result)
                return
            except psycopg.OperationalError as exc:
                log.warning("database write failed (attempt %d/%d): %s",
                            attempt, self.max_retries, exc)
                self.close()
                if attempt == self.max_retries:
                    raise
                time.sleep(min(2 ** attempt, 15))

    def _write(self, topic: str, result: BatchResult) -> None:
        conn = self.conn
        with conn.transaction(), conn.cursor() as cur:
            if result.windows:
                cur.executemany(
                    UPSERT_WINDOW,
                    [
                        (w.sensor_id, w.window_start, w.window_end, w.event_count,
                         w.value_sum, w.value_avg, w.is_closed)
                        for w in result.windows
                    ],
                )
            if result.late_events:
                cur.executemany(
                    INSERT_LATE,
                    [
                        (e.topic, e.partition, e.offset, e.reading.event_id, e.reading.sensor_id,
                         e.reading.event_time, e.reading.temperature_c, e.window_start,
                         e.window_end, e.watermark)
                        for e in result.late_events
                    ],
                )
            if result.dead_letters:
                cur.executemany(
                    INSERT_DEAD_LETTER,
                    [
                        (d.topic, d.partition, d.offset, d.message_key, d.raw_payload,
                         d.reason, d.detail)
                        for d in result.dead_letters
                    ],
                )
            if result.entity_states:
                cur.executemany(
                    UPSERT_WATERMARK,
                    [(s.sensor_id, s.partition, s.max_event_time) for s in result.entity_states],
                )
            cur.executemany(
                UPSERT_OFFSET,
                [(topic, partition, offset) for partition, offset in sorted(result.offsets.items())],
            )
