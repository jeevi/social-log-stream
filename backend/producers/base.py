"""Shared produce logic for the Kafka producers."""
import json
import logging
from datetime import datetime

from kafka.errors import KafkaError

from models.events import StreamEvent

logger = logging.getLogger(__name__)


class ProduceError(RuntimeError):
    """Raised when an event could not be written to Kafka."""


def serialize_value(value) -> bytes:
    return json.dumps(value).encode("utf-8")


def serialize_key(key: str) -> bytes:
    return key.encode("utf-8")


class BaseEventProducer:
    """Stamps an event, sends it keyed by user id, and (by default) waits for the broker ack.

    Waiting on the send future is what makes ``acks=all`` observable: without it a
    failed write is silently dropped and the caller still reports success.
    """

    def __init__(self, kafka_producer, topic: str, ack_timeout: float = 10.0):
        self._producer = kafka_producer
        self.topic = topic
        self._ack_timeout = ack_timeout

    def produce_event(self, event: StreamEvent, wait_for_ack: bool = True) -> str:
        stamped = event.model_copy(update={"timestamp": datetime.now()})
        payload = stamped.model_dump(mode="json")
        try:
            future = self._producer.send(self.topic, key=stamped.user_id, value=payload)
            if wait_for_ack:
                future.get(timeout=self._ack_timeout)
        except KafkaError as exc:
            logger.warning("Failed to produce event %s: %s", stamped.event_id, exc)
            raise ProduceError(f"Could not write event {stamped.event_id} to {self.topic}: {exc}") from exc
        return stamped.event_id

    def close(self) -> None:
        try:
            self._producer.flush()
        finally:
            self._producer.close()
