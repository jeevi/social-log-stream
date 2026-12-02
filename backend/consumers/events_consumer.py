import json
import logging
import threading
from collections import Counter, deque
from datetime import datetime
from typing import Callable, Dict, List, Optional

from kafka import KafkaConsumer
from kafka.errors import KafkaError
from pydantic import ValidationError

from config import Settings
from models.events import EventType, StreamEvent

logger = logging.getLogger(__name__)


def deserialize_value(raw: bytes):
    return json.loads(raw.decode("utf-8"))


def deserialize_key(raw: Optional[bytes]) -> Optional[str]:
    return raw.decode("utf-8") if raw is not None else None


class SocialStreamConsumer:
    """Consumes events, keeping a bounded window of recent events plus running counts."""

    def __init__(self, settings: Optional[Settings] = None, kafka_consumer=None, max_events: Optional[int] = None):
        settings = settings or Settings()
        if kafka_consumer is None:
            kafka_consumer = KafkaConsumer(
                settings.topic,
                bootstrap_servers=list(settings.bootstrap_servers),
                value_deserializer=deserialize_value,
                key_deserializer=deserialize_key,
                group_id=settings.consumer_group,
                auto_offset_reset=settings.auto_offset_reset,
                enable_auto_commit=True,
                # Lets the poll loop wake up regularly to notice close().
                consumer_timeout_ms=1000,
            )
        self.kafka_consumer = kafka_consumer
        self.event_handlers: Dict[EventType, Callable[[StreamEvent], None]] = {}
        self.invalid_messages = 0
        self._events = deque(maxlen=max_events or settings.max_retained_events)
        self._counts: Counter = Counter()
        self._lock = threading.Lock()
        self._stop = threading.Event()

    def register_event_handler(self, event_type: EventType, handler: Callable[[StreamEvent], None]) -> None:
        self.event_handlers[event_type] = handler

    def handle_message(self, message) -> Optional[dict]:
        """Validate one Kafka message, record it, and run its handler. Returns the record or None."""
        try:
            event = StreamEvent(**message.value)
        except (ValidationError, TypeError) as exc:
            self.invalid_messages += 1
            logger.warning("Skipping malformed message: %s", exc)
            return None

        record = {
            "event_id": event.event_id,
            "event_type": event.event_type,
            "timestamp": event.timestamp,
            "user_id": event.user_id,
            "session_id": event.session_id,
            "data": event.data,
            "processed_at": datetime.now(),
        }
        with self._lock:
            self._events.append(record)
            self._counts[event.event_type] += 1

        handler = self.event_handlers.get(event.event_type)
        if handler is None:
            logger.debug("No handler for event type %s", event.event_type)
        else:
            try:
                handler(event)
            except Exception:  # a bad handler must not kill the consumer thread
                logger.exception("Handler for %s failed", event.event_type)
        return record

    def start_consuming(self) -> None:
        while not self._stop.is_set():
            try:
                for message in self.kafka_consumer:
                    self.handle_message(message)
                    if self._stop.is_set():
                        break
            except KafkaError:
                logger.exception("Kafka error while consuming; retrying")
                self._stop.wait(1.0)

    def get_processed_events(self) -> List[dict]:
        """The retained window of events, oldest first (a copy)."""
        with self._lock:
            return list(self._events)

    def get_event_counts(self) -> Dict[EventType, int]:
        with self._lock:
            return dict(self._counts)

    @property
    def total_processed(self) -> int:
        with self._lock:
            return sum(self._counts.values())

    def close(self) -> None:
        self._stop.set()
        try:
            self.kafka_consumer.close()
        except Exception:
            logger.exception("Error closing consumer")
