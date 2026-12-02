"""Producer for the single-broker setup (docker-compose.yml)."""
from typing import Optional

from kafka import KafkaProducer

from config import Settings
from producers.base import BaseEventProducer, serialize_key, serialize_value

SINGLE_BROKER_TOPIC = "streamsocial-events"


class SocialStreamProducer(BaseEventProducer):
    def __init__(self, settings: Optional[Settings] = None, kafka_producer=None):
        settings = settings or Settings()
        if kafka_producer is None:
            kafka_producer = KafkaProducer(
                bootstrap_servers=list(settings.bootstrap_servers),
                value_serializer=serialize_value,
                key_serializer=serialize_key,
            )
        super().__init__(kafka_producer, SINGLE_BROKER_TOPIC, settings.ack_timeout_seconds)
