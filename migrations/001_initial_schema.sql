-- 001: results, late events, dead letters and the consumer's own state.
--
-- None of the tables has a wall-clock column (no now() defaults): every value
-- is derived from the Kafka records, so processing the same records twice
-- produces byte-identical tables.

-- One row per sensor and tumbling window. Written with an upsert keyed by
-- (sensor_id, window_start) that stores absolute values, never increments.
CREATE TABLE window_aggregates (
    sensor_id     TEXT             NOT NULL,
    window_start  TIMESTAMPTZ      NOT NULL,
    window_end    TIMESTAMPTZ      NOT NULL,
    event_count   INTEGER          NOT NULL CHECK (event_count > 0),
    value_sum     DOUBLE PRECISION NOT NULL,
    value_avg     DOUBLE PRECISION NOT NULL,
    is_closed     BOOLEAN          NOT NULL,  -- false = watermark has not passed window_end yet
    PRIMARY KEY (sensor_id, window_start),
    CHECK (window_end > window_start)
);

-- Valid events that arrived after their window had closed. Kept, never mixed
-- into window_aggregates. Identified by their Kafka coordinates.
CREATE TABLE late_events (
    kafka_topic      TEXT             NOT NULL,
    kafka_partition  INTEGER          NOT NULL,
    kafka_offset     BIGINT           NOT NULL,
    event_id         TEXT             NOT NULL,
    sensor_id        TEXT             NOT NULL,
    event_time       TIMESTAMPTZ      NOT NULL,
    temperature_c    DOUBLE PRECISION NOT NULL,
    window_start     TIMESTAMPTZ      NOT NULL,
    window_end       TIMESTAMPTZ      NOT NULL,
    watermark        TIMESTAMPTZ      NOT NULL,  -- watermark at the moment it was rejected
    PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)
);
CREATE INDEX late_events_window_idx ON late_events (sensor_id, window_start);
CREATE INDEX late_events_event_id_idx ON late_events (event_id);

-- Messages that failed validation, with the reason. Raw payload kept for replay/debugging.
CREATE TABLE dead_letters (
    kafka_topic      TEXT    NOT NULL,
    kafka_partition  INTEGER NOT NULL,
    kafka_offset     BIGINT  NOT NULL,
    message_key      TEXT,
    raw_payload      TEXT    NOT NULL,
    error_reason     TEXT    NOT NULL,
    error_detail     TEXT    NOT NULL,
    PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)
);
CREATE INDEX dead_letters_reason_idx ON dead_letters (error_reason);

-- Next offset to read per partition. Updated in the SAME transaction as the
-- result tables, so it always describes exactly what the results contain.
CREATE TABLE consumer_offsets (
    topic            TEXT    NOT NULL,
    kafka_partition  INTEGER NOT NULL,
    next_offset      BIGINT  NOT NULL CHECK (next_offset >= 0),
    PRIMARY KEY (topic, kafka_partition)
);

-- Highest accepted event time per sensor (watermark = max_event_time - allowed lateness).
CREATE TABLE entity_watermarks (
    sensor_id        TEXT        PRIMARY KEY,
    kafka_partition  INTEGER     NOT NULL,
    max_event_time   TIMESTAMPTZ NOT NULL
);
