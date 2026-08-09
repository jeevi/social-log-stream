import json
from kafka import KafkaConsumer
from models.events import StreamEvent
from models.events import EventType
from typing import Dict, Callable
from datetime import datetime

class SocialStreamConsumer:
    def __init__(self, bootstrap_servers=[
        "localhost:9092", "localhost:9093", "localhost:9094"
        ], group_id="streamsocial-cluster-consumers"):
        self.kafka_consumer = KafkaConsumer(
            "streamsocial-events-clustered",
            bootstrap_servers=bootstrap_servers,
            value_deserializer=lambda v: json.loads(v.decode('utf-8')),
            key_deserializer=lambda v: v.decode('utf-8'),
            group_id=group_id,
            auto_offset_reset='latest',
            enable_auto_commit=True)
        self.event_handlers : Dict[EventType, Callable] = {}
        self.processed_events : List[Dict] = []


    def register_event_handler(self, event_type: EventType, handler: Callable):
        self.event_handlers[event_type] = handler
    
    def start_consuming(self):
        for message in self.kafka_consumer:
            event = StreamEvent(**message.value)
            self.processed_events.append({
                "event_id": event.event_id,
                "event_type": event.event_type,
                "timestamp": event.timestamp,
                "user_id": event.user_id,
                "session_id": event.session_id,
                "data": event.data,
                "processed_at": None,
            })
            self.processed_events[-1]["processed_at"] = datetime.now()

            if event.event_type in self.event_handlers:
                self.event_handlers[event.event_type](event)
            else:
                print(f"No handler found for event type: {event.event_type}")

    def get_processed_events(self):
        return self.processed_events

    def close(self):
        self.kafka_consumer.close()