"""Thin helpers around confluent-kafka (topic setup and client configuration)."""

from __future__ import annotations

import logging
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from pipeline.config import KafkaSettings

log = logging.getLogger(__name__)


def producer_config(kafka: KafkaSettings) -> dict[str, object]:
    return {
        "bootstrap.servers": kafka.bootstrap_servers,
        # Idempotence: broker de-duplicates retries and keeps per-partition order
        # even with several in-flight requests (implies acks=all, retries>0).
        "enable.idempotence": True,
        "acks": "all",
        "max.in.flight.requests.per.connection": 5,
        "linger.ms": 10,
        "batch.num.messages": 10_000,
        "compression.type": "lz4",
        # Same key -> same partition, compatible with the Java client.
        "partitioner": "murmur2_random",
    }


def consumer_config(kafka: KafkaSettings, group_id: str | None = None) -> dict[str, object]:
    return {
        "bootstrap.servers": kafka.bootstrap_servers,
        "group.id": group_id or kafka.consumer_group,
        # Offsets are committed by hand, only after the database transaction.
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
        "partition.assignment.strategy": "range",
        # A crashed consumer is noticed after 10 s instead of the default 45 s,
        # so its partitions are reassigned (and the restart resumes) sooner.
        "session.timeout.ms": 10_000,
        "heartbeat.interval.ms": 3_000,
    }


def wait_for_broker(kafka: KafkaSettings, timeout_s: float = 120.0) -> AdminClient:
    admin = AdminClient({"bootstrap.servers": kafka.bootstrap_servers})
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            admin.list_topics(timeout=5)
            return admin
        except KafkaException as exc:
            if time.monotonic() > deadline:
                raise
            log.info("waiting for Kafka at %s (%s)", kafka.bootstrap_servers, exc)
            time.sleep(2)


def ensure_topic(admin: AdminClient, kafka: KafkaSettings) -> None:
    """Create the topic with the configured partition count if it does not exist."""
    topic = NewTopic(
        kafka.topic,
        num_partitions=kafka.partitions,
        replication_factor=kafka.replication_factor,
    )
    future = admin.create_topics([topic])[kafka.topic]
    try:
        future.result()
        log.info("created topic %s with %d partitions", kafka.topic, kafka.partitions)
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
        actual = len(admin.list_topics(kafka.topic, timeout=10).topics[kafka.topic].partitions)
        if actual != kafka.partitions:
            log.warning(
                "topic %s exists with %d partitions, expected %d", kafka.topic, actual, kafka.partitions
            )
        else:
            log.info("topic %s already exists (%d partitions)", kafka.topic, actual)


def topic_end_offsets(kafka: KafkaSettings, timeout_s: float = 60.0) -> dict[int, int]:
    """High watermark of every partition (= number of records ever written).

    Retries while a freshly created topic is still electing partition leaders.
    """
    consumer = Consumer(consumer_config(kafka, group_id="offset-inspector"))
    deadline = time.monotonic() + timeout_s
    try:
        while True:
            try:
                metadata = consumer.list_topics(kafka.topic, timeout=10).topics[kafka.topic]
                if metadata.error is not None:
                    raise KafkaException(metadata.error)
                return {
                    partition: consumer.get_watermark_offsets(
                        TopicPartition(kafka.topic, partition), timeout=10
                    )[1]
                    for partition in metadata.partitions
                }
            except KafkaException as exc:
                if time.monotonic() > deadline:
                    raise
                log.info("topic %s not ready yet (%s), retrying", kafka.topic, exc)
                time.sleep(1)
    finally:
        consumer.close()


def new_producer(kafka: KafkaSettings) -> Producer:
    return Producer(producer_config(kafka))
