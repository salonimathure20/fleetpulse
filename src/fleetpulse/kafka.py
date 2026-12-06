"""Thin wrappers around confluent-kafka.

Services depend on the small `Publisher` protocol rather than on Kafka directly,
which keeps business logic testable without a broker.
"""
from __future__ import annotations

import logging
import threading
import time
from typing import Protocol

from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from fleetpulse import config

log = logging.getLogger(__name__)


class Publisher(Protocol):
    def publish(self, topic: str, key: str, value: bytes) -> None:
        """Blocks until the broker acknowledges the record, or raises."""


class PublishError(RuntimeError):
    pass


class KafkaPublisher:
    """Durable publish: idempotent producer, acks=all, and publish() waits for the ack.

    Use for records that must not be lost (directives, alerts, work-order actions).

    A background thread drives delivery callbacks so many request threads can
    publish concurrently and each one waits only for its own record.
    """

    def __init__(self, bootstrap: str = config.KAFKA_BOOTSTRAP, timeout_s: float = 5.0):
        self._timeout_s = timeout_s
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 5,
                "client.id": f"fleetpulse-{config.INSTANCE_ID}",
            }
        )
        self._stop = threading.Event()
        self._poller = threading.Thread(target=self._poll_loop, name="kafka-poll", daemon=True)
        self._poller.start()

    def _poll_loop(self) -> None:
        while not self._stop.is_set():
            self._producer.poll(0.1)

    def publish(self, topic: str, key: str, value: bytes) -> None:
        done = threading.Event()
        result: dict[str, object] = {}

        def on_delivery(err, _msg) -> None:
            result["err"] = err
            done.set()

        self._producer.produce(topic, key=key.encode(), value=value, on_delivery=on_delivery)
        if not done.wait(self._timeout_s):
            raise PublishError(f"timed out after {self._timeout_s}s publishing to {topic}")
        if result.get("err") is not None:
            raise PublishError(str(result["err"]))

    def close(self) -> None:
        self._stop.set()
        self._poller.join(timeout=2)
        self._producer.flush(5)


class TelemetryPublisher:
    """High-volume, loss-tolerant publish for telemetry samples.

    produce() returns immediately and records are batched (linger.ms). If the
    local buffer is full the sample is dropped and counted: the next sample a
    few hundred ms later supersedes it, and blocking a robot's stream on Kafka
    back-pressure would be worse than a gap.
    """

    def __init__(self, bootstrap: str = config.KAFKA_BOOTSTRAP):
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "acks": "1",
                "linger.ms": 20,
                "compression.type": "lz4",
                "client.id": f"fleetpulse-{config.INSTANCE_ID}",
            }
        )
        self.dropped = 0
        self.failed = 0
        self._stop = threading.Event()
        self._poller = threading.Thread(target=self._poll_loop, name="kafka-poll", daemon=True)
        self._poller.start()

    def _poll_loop(self) -> None:
        while not self._stop.is_set():
            self._producer.poll(0.1)

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.failed += 1

    def publish(self, topic: str, key: str, value: bytes) -> None:
        try:
            self._producer.produce(topic, key=key.encode(), value=value, on_delivery=self._on_delivery)
        except BufferError:
            self.dropped += 1

    def close(self) -> None:
        self._stop.set()
        self._poller.join(timeout=2)
        self._producer.flush(5)


def make_consumer(group_id: str, *, offset_reset: str = "earliest", auto_commit: bool = False) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "group.id": group_id,
            "auto.offset.reset": offset_reset,
            "enable.auto.commit": auto_commit,
            "client.id": f"fleetpulse-{config.INSTANCE_ID}",
        }
    )


def broadcast_consumer(topics: list[str], *, from_beginning: bool) -> Consumer:
    """A consumer that reads every partition of `topics`, without a consumer group.

    It uses assign() instead of subscribe(), so every replica sees every record:
    - from_beginning=True: rebuild a full in-memory view from the log on startup
      (each replica becomes a complete read replica).
    - from_beginning=False: only new records (fan-out, e.g. directives to whichever
      replica holds the robot's stream).
    """
    from confluent_kafka import OFFSET_BEGINNING, OFFSET_END, TopicPartition

    start = OFFSET_BEGINNING if from_beginning else OFFSET_END
    consumer = Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "group.id": f"broadcast-{config.INSTANCE_ID}",  # required by the client; never joined or committed
            "enable.auto.commit": False,
            "client.id": f"fleetpulse-{config.INSTANCE_ID}",
        }
    )
    meta = consumer.list_topics(timeout=10)
    consumer.assign(
        [TopicPartition(t, p, start) for t in topics for p in meta.topics[t].partitions]
    )
    return consumer


def ensure_topics(topics: list[str] = config.ALL_TOPICS, partitions: int = config.TOPIC_PARTITIONS) -> None:
    """Create topics if missing. Safe to call from every service at startup."""
    admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    existing = set(admin.list_topics(timeout=10).topics)
    missing = [NewTopic(t, num_partitions=partitions, replication_factor=1) for t in topics if t not in existing]
    for topic, fut in (admin.create_topics(missing) if missing else {}).items():
        try:
            fut.result()
            log.info("event=topic_created topic=%s partitions=%d", topic, partitions)
        except KafkaException as exc:  # another service may have won the race
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise
    _wait_for_leaders(admin, topics)


def _wait_for_leaders(admin: AdminClient, topics: list[str], timeout_s: float = 30.0) -> None:
    """Block until every partition of `topics` has an elected leader.

    create_topics() returns before leaders are elected, and reading offsets
    from a leaderless partition fails with NOT_LEADER_FOR_PARTITION. Waiting
    here means no service starts consuming a half-created topic.
    """
    deadline = time.monotonic() + timeout_s
    while True:
        meta = admin.list_topics(timeout=10).topics
        pending = [
            f"{t}[{p}]" for t in topics
            for p, pm in (meta[t].partitions.items() if t in meta and meta[t].error is None else [(-1, None)])
            if pm is None or pm.leader < 0
        ]
        if not pending:
            return
        if time.monotonic() > deadline:
            raise RuntimeError(f"partitions without a leader after {timeout_s:.0f}s: {pending[:5]}")
        time.sleep(0.5)
