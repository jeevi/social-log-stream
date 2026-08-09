import json
import time
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from models.events import StreamEvent
from datetime import datetime

class ClusterEventsProducer:
    def __init__(self, bootstrap_servers=["localhost:9092", "localhost:9093", "localhost:9094"]):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            acks='all',
            retries=10,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda v: v.encode('utf-8'),
        )
        self.topic = 'streamsocial-events-clustered'
        self.create_topic_if_not_exists(self.topic)

    def create_topic_if_not_exists(self, topic_name):
        admin = KafkaAdminClient(bootstrap_servers=['localhost:9092', 'localhost:9093', 'localhost:9094'])
        try:
            if topic_name not in admin.list_topics():
                admin.create_topics([NewTopic(name=topic_name, num_partitions=9, replication_factor=3)])
        finally:
            admin.close()

    def produce_event(self, event: StreamEvent):
        event = StreamEvent(
            event_type=event.event_type,
            event_id=event.event_id,
            timestamp=datetime.now(),
            user_id=event.user_id,
            session_id=event.session_id,
            data=event.data,
        )
        self.producer.send(self.topic, key=event.user_id, value=json.loads(event.json()))
        return event.event_id