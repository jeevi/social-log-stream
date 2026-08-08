from models.events import StreamEvent
from kafka import KafkaProducer
import json
import uuid
from datetime import datetime

class SocialStreamProducer:
    def __init__(self, bootstrap_servers=[
        "localhost:9092", "localhost:9093", "localhost:9094"
        ]):
        self.kafka_producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda v: v.encode('utf-8'))

        self.topic = "streamsocial-events"

    def produce_event(self, event: StreamEvent):
        event = StreamEvent(
            event_type=event.event_type,
            event_id=event.event_id,
            timestamp=datetime.now(),
            user_id=event.user_id,
            session_id=event.session_id,
            data=event.data,
        )
        self.kafka_producer.send(self.topic, key=event.user_id, value=json.loads(event.json()))
        return event.event_id