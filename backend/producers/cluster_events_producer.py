"""Producer for the multi-broker cluster (docker-compose-cluster.yml)."""
import logging
from typing import Callable, Optional

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from config import Settings
from producers.base import BaseEventProducer, serialize_key, serialize_value

logger = logging.getLogger(__name__)


def ensure_topic(settings: Settings, admin_factory: Callable = KafkaAdminClient) -> bool:
    """Create the event topic if it is missing. Returns True when it was created.

    The topic is created with the configured replication factor and an explicit
    ``min.insync.replicas`` so that ``acks=all`` is only acknowledged once enough
    replicas have the write.
    """
    admin = admin_factory(bootstrap_servers=list(settings.bootstrap_servers))
    try:
        if settings.topic in admin.list_topics():
            return False
        topic = NewTopic(
            name=settings.topic,
            num_partitions=settings.partitions,
            replication_factor=settings.replication_factor,
            topic_configs={"min.insync.replicas": str(settings.min_insync_replicas)},
        )
        try:
            admin.create_topics([topic])
        except TopicAlreadyExistsError:
            # Another process created it between list_topics() and create_topics().
            return False
        logger.info("Created topic %s", settings.topic)
        return True
    finally:
        admin.close()


def build_kafka_producer(settings: Settings) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=list(settings.bootstrap_servers),
        acks="all",
        retries=10,
        # One in-flight request keeps ordering intact when a retry happens.
        max_in_flight_requests_per_connection=1,
        value_serializer=serialize_value,
        key_serializer=serialize_key,
    )


class ClusterEventsProducer(BaseEventProducer):
    def __init__(
        self,
        settings: Optional[Settings] = None,
        kafka_producer=None,
        ensure_topic_fn: Optional[Callable[[Settings], bool]] = ensure_topic,
    ):
        settings = settings or Settings()
        if ensure_topic_fn is not None:
            ensure_topic_fn(settings)
        if kafka_producer is None:
            kafka_producer = build_kafka_producer(settings)
        super().__init__(kafka_producer, settings.topic, settings.ack_timeout_seconds)
