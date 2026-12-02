"""Fakes shared by the unit tests. Nothing here talks to Kafka or Docker."""
import threading
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Dict, List, Optional

import pytest
from fastapi.testclient import TestClient

from config import BrokerInfo, Settings
from main import Dependencies, create_app
from models.events import EventType, StreamEvent

BASE_TIME = datetime(2026, 1, 1, 12, 0, 0)


def make_stream_event(event_type=EventType.CONTENT_CREATION, data=None, seconds=0, event_id="e1", user_id="u1") -> StreamEvent:
    return StreamEvent(
        event_type=event_type,
        event_id=event_id,
        timestamp=BASE_TIME + timedelta(seconds=seconds),
        user_id=user_id,
        session_id="s1",
        data=data or {},
    )


def make_record(event_type=EventType.CONTENT_CREATION, data=None, seconds=0, event_id="e1") -> dict:
    return {
        "event_id": event_id,
        "event_type": event_type,
        "timestamp": BASE_TIME + timedelta(seconds=seconds),
        "user_id": "u1",
        "session_id": "s1",
        "data": data or {},
        "processed_at": BASE_TIME,
    }


def make_message(event: StreamEvent) -> SimpleNamespace:
    """What a KafkaConsumer yields after the value deserializer has run."""
    return SimpleNamespace(value=event.model_dump(mode="json"))


class FakeProducer:
    def __init__(self, error: Optional[Exception] = None):
        self.events: List[StreamEvent] = []
        self.error = error
        self.closed = False

    def produce_event(self, event, wait_for_ack=True):
        if self.error:
            raise self.error
        self.events.append(event)
        return event.event_id

    def close(self):
        self.closed = True


class FakeConsumer:
    def __init__(self, records: Optional[List[dict]] = None, counts: Optional[Dict[EventType, int]] = None):
        self.records = records or []
        self.counts = counts or {}
        self.started = threading.Event()
        self.closed = False

    def start_consuming(self):
        self.started.set()

    def get_processed_events(self):
        return list(self.records)

    def get_event_counts(self):
        return dict(self.counts)

    @property
    def total_processed(self):
        return sum(self.counts.values())

    def close(self):
        self.closed = True


class FakeAdmin:
    def __init__(self, live_brokers=(1, 2, 3), topics=("t",), partitions=None, groups=None):
        self.live_brokers = list(live_brokers)
        self.topics = list(topics)
        self.partitions = partitions if partitions is not None else []
        self.groups = groups or []
        self.fail = False
        self.closed = False

    def describe_cluster(self):
        if self.fail:
            raise RuntimeError("broker unavailable")
        return {"brokers": [{"node_id": b, "host": "localhost", "port": 9090 + b} for b in self.live_brokers]}

    def list_topics(self):
        return list(self.topics)

    def describe_topics(self, topics):
        if self.fail:
            raise RuntimeError("broker unavailable")
        return [{"topic": topics[0], "partitions": self.partitions}]

    def list_consumer_groups(self):
        return list(self.groups)

    def close(self):
        self.closed = True


class DockerRecorder:
    def __init__(self, error: Optional[Exception] = None):
        self.calls: List[tuple] = []
        self.error = error

    def __call__(self, *args):
        self.calls.append(args)
        if self.error:
            raise self.error
        return ""


BROKERS = tuple(BrokerInfo(i, "localhost", 9090 + i, f"kafka-broker-{i}") for i in (1, 2, 3))


@pytest.fixture
def settings():
    return Settings(
        bootstrap_servers=tuple(f"{b.host}:{b.port}" for b in BROKERS),
        brokers=BROKERS,
        topic="test-topic",
        enable_fault_injection=True,
        cors_origins=("http://localhost:3000",),
    )


@pytest.fixture
def producer():
    return FakeProducer()


@pytest.fixture
def consumers():
    return [FakeConsumer(), FakeConsumer(), FakeConsumer()]


@pytest.fixture
def admin():
    return FakeAdmin()


@pytest.fixture
def docker():
    return DockerRecorder()


@pytest.fixture
def deps(producer, consumers, admin, docker):
    return Dependencies(producer=producer, consumers=consumers, admin_client=admin, run_docker=docker)


@pytest.fixture
def client(settings, deps):
    with TestClient(create_app(settings=settings, deps=deps)) as test_client:
        yield test_client
