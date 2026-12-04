"""Kafka producer, consumer, topic admin, and in-memory test broker."""

import json
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any, Protocol

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from voiceguard.observability.logging import get_logger

logger = get_logger(__name__)


@dataclass
class BrokerMessage:
    topic: str
    key: str | None
    value: dict[str, Any] | None
    raw_handle: Any = None
    raw_bytes: bytes | None = None
    decode_error: str | None = None
    partition: int = 0
    offset: int = 0


class MessageProducer(Protocol):
    """Abstract producer interface shared by Kafka and InMemory test broker."""

    def publish(self, topic: str, key: str, value: dict[str, Any]) -> None: ...


class MessageConsumer(Protocol):
    """Abstract consumer interface shared by Kafka and InMemory test broker."""

    def poll_message(self, timeout_seconds: float = 1.0) -> BrokerMessage | None: ...

    def commit_message(self, message: BrokerMessage) -> None: ...

    def seek_message(self, message: BrokerMessage) -> None: ...

    def close(self) -> None: ...


class ConfluentKafkaProducer:
    """Synchronous-flush Kafka producer preserving per-call key ordering."""

    def __init__(self, bootstrap_servers: str) -> None:
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "retries": 3,
                "message.timeout.ms": 5000,
            }
        )

    def publish(self, topic: str, key: str, value: dict[str, Any]) -> None:
        delivery_error: list[str] = []

        def _on_delivery(err: Any, _msg: Any) -> None:
            if err is not None:
                delivery_error.append(str(err))

        payload = json.dumps(value, separators=(",", ":")).encode("utf-8")
        self._producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=payload,
            on_delivery=_on_delivery,
        )
        remaining = self._producer.flush(timeout=5.0)
        if remaining > 0:
            raise TimeoutError(f"Kafka producer flush timed out with {remaining} unsent messages")
        if delivery_error:
            raise RuntimeError(f"Kafka delivery failed: {delivery_error[0]}")

    def publish_many(self, items: list[tuple[str, str, dict[str, Any]]]) -> list[str | None]:
        """Produce a batch of messages and flush once, returning per-item error or None."""
        errors: list[str | None] = [None] * len(items)
        for idx, (topic, key, value) in enumerate(items):
            try:
                payload = json.dumps(value, separators=(",", ":")).encode("utf-8")
            except Exception as exc:  # noqa: BLE001
                errors[idx] = f"Serialization error: {exc}"
                continue

            def _on_delivery(err: Any, _msg: Any, i: int = idx) -> None:
                if err is not None:
                    errors[i] = str(err)

            self._producer.produce(
                topic=topic,
                key=key.encode("utf-8"),
                value=payload,
                on_delivery=_on_delivery,
            )
        remaining = self._producer.flush(timeout=10.0)
        if remaining > 0:
            for idx in range(len(items)):
                if errors[idx] is None:
                    errors[idx] = f"Kafka batch flush timed out ({remaining} unsent)"
        return errors


class ConfluentKafkaConsumer:
    """Manual-commit Kafka consumer for at-least-once audit processing."""

    def __init__(self, bootstrap_servers: str, group_id: str, topics: list[str]) -> None:
        self._consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "session.timeout.ms": 15000,
            }
        )
        self._consumer.subscribe(topics)

    def poll_message(self, timeout_seconds: float = 1.0) -> BrokerMessage | None:
        msg = self._consumer.poll(timeout=timeout_seconds)
        if msg is None:
            return None
        if msg.error():
            err_code = msg.error().code()
            if err_code == KafkaError._PARTITION_EOF:
                return None
            raise RuntimeError(f"Kafka consumer error: {msg.error()}")
        raw_val = msg.value()
        raw_key = msg.key().decode("utf-8", errors="replace") if msg.key() else None
        msg_partition = int(msg.partition())
        msg_offset = int(msg.offset())
        if not raw_val:
            return BrokerMessage(
                topic=msg.topic(),
                key=raw_key,
                value=None,
                raw_handle=msg,
                raw_bytes=raw_val,
                decode_error="Empty message payload",
                partition=msg_partition,
                offset=msg_offset,
            )
        try:
            parsed = json.loads(raw_val.decode("utf-8"))
            if not isinstance(parsed, dict):
                return BrokerMessage(
                    topic=msg.topic(),
                    key=raw_key,
                    value=None,
                    raw_handle=msg,
                    raw_bytes=raw_val,
                    decode_error=f"Expected JSON object, got {type(parsed).__name__}",
                    partition=msg_partition,
                    offset=msg_offset,
                )
        except Exception as exc:  # noqa: BLE001
            return BrokerMessage(
                topic=msg.topic(),
                key=raw_key,
                value=None,
                raw_handle=msg,
                raw_bytes=raw_val,
                decode_error=f"Malformed JSON payload: {exc}",
                partition=msg_partition,
                offset=msg_offset,
            )

        return BrokerMessage(
            topic=msg.topic(),
            key=raw_key,
            value=parsed,
            raw_handle=msg,
            raw_bytes=raw_val,
            partition=msg_partition,
            offset=msg_offset,
        )

    def commit_message(self, message: BrokerMessage) -> None:
        if message.raw_handle is not None:
            self._consumer.commit(message=message.raw_handle, asynchronous=False)

    def seek_message(self, message: BrokerMessage) -> None:
        self._consumer.seek(TopicPartition(message.topic, message.partition, message.offset))

    def close(self) -> None:
        self._consumer.close()


class InMemoryBroker(MessageProducer, MessageConsumer):
    """Deterministic in-memory Kafka broker double for fast unit/invariant tests without Docker."""

    def __init__(self, subscribe_topics: list[str] | None = None) -> None:
        self.topics: dict[str, deque[BrokerMessage]] = defaultdict(deque)
        self.subscribe_topics = subscribe_topics or []
        self.fail_next_publishes: int = 0
        self.fail_topics: set[str] = set()
        self.committed_messages: list[BrokerMessage] = []
        self._next_offsets: dict[tuple[str, int], int] = defaultdict(int)
        self.committed_offsets: dict[tuple[str, int], int] = {}

    def publish(self, topic: str, key: str, value: dict[str, Any], partition: int = 0) -> None:
        if topic in self.fail_topics:
            raise RuntimeError(f"Simulated broker failure for topic '{topic}'")
        if self.fail_next_publishes > 0:
            self.fail_next_publishes -= 1
            raise RuntimeError("Simulated Kafka broker outage")
        offset = self._next_offsets[(topic, partition)]
        self._next_offsets[(topic, partition)] = offset + 1
        self.topics[topic].append(
            BrokerMessage(topic=topic, key=key, value=dict(value), partition=partition, offset=offset)
        )

    def publish_raw(
        self, topic: str, key: str | None, raw_bytes: bytes, decode_error: str | None = None, partition: int = 0
    ) -> None:
        offset = self._next_offsets[(topic, partition)]
        self._next_offsets[(topic, partition)] = offset + 1
        self.topics[topic].append(
            BrokerMessage(
                topic=topic,
                key=key,
                value=None,
                raw_bytes=raw_bytes,
                decode_error=decode_error,
                partition=partition,
                offset=offset,
            )
        )

    def poll_message(self, timeout_seconds: float = 1.0) -> BrokerMessage | None:
        for topic in self.subscribe_topics:
            queue = self.topics.get(topic)
            if queue:
                return queue.popleft()
        return None

    def commit_message(self, message: BrokerMessage) -> None:
        self.committed_messages.append(message)
        self.committed_offsets[(message.topic, message.partition)] = message.offset + 1

    def seek_message(self, message: BrokerMessage) -> None:
        self.topics[message.topic].appendleft(message)

    def close(self) -> None:
        return None


def ensure_topics_exist(
    bootstrap_servers: str,
    topic_names: list[str],
    num_partitions: int = 3,
    replication_factor: int = 1,
) -> None:
    """Create required Kafka topics idempotently on KRaft broker."""
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    metadata = admin.list_topics(timeout=10.0)
    existing = set(metadata.topics.keys())
    to_create = [
        NewTopic(
            topic=name,
            num_partitions=num_partitions,
            replication_factor=replication_factor,
        )
        for name in topic_names
        if name not in existing
    ]
    if not to_create:
        return
    futures = admin.create_topics(to_create)
    for topic_name, future in futures.items():
        try:
            future.result(timeout=10.0)
            logger.info("Created Kafka topic", extra={"extra_data": {"topic": topic_name}})
        except Exception as exc:  # noqa: BLE001
            if "already exists" not in str(exc).lower():
                raise
