import json
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from kafka.errors import KafkaError

from config import Settings
from consumers.events_consumer import SocialStreamConsumer, deserialize_key, deserialize_value
from models.events import EventType
from tests.conftest import make_message, make_stream_event


def make_consumer(kafka=None, max_events=None):
    return SocialStreamConsumer(Settings(), kafka_consumer=kafka or MagicMock(), max_events=max_events)


def test_deserializers():
    assert deserialize_value(json.dumps({"a": 1}).encode()) == {"a": 1}
    assert deserialize_key(b"user") == "user"
    assert deserialize_key(None) is None


def test_handle_message_records_the_event():
    consumer = make_consumer()
    record = consumer.handle_message(make_message(make_stream_event(EventType.CONTENT_LIKE, {"post_id": "p"})))

    assert record["event_type"] == EventType.CONTENT_LIKE
    assert record["data"] == {"post_id": "p"}
    assert record["processed_at"] is not None
    assert consumer.get_processed_events() == [record]
    assert consumer.total_processed == 1
    assert consumer.get_event_counts() == {EventType.CONTENT_LIKE: 1}


def test_malformed_messages_are_counted_and_skipped():
    consumer = make_consumer()
    assert consumer.handle_message(SimpleNamespace(value={"event_type": "nope"})) is None
    assert consumer.handle_message(SimpleNamespace(value="not a dict")) is None
    assert consumer.invalid_messages == 2
    assert consumer.get_processed_events() == []
    assert consumer.total_processed == 0


def test_retained_window_is_bounded_but_counts_are_cumulative():
    consumer = make_consumer(max_events=3)
    for i in range(10):
        consumer.handle_message(make_message(make_stream_event(event_id=f"e{i}", seconds=i)))
    assert [e["event_id"] for e in consumer.get_processed_events()] == ["e7", "e8", "e9"]
    assert consumer.total_processed == 10


def test_max_events_defaults_to_the_setting():
    consumer = SocialStreamConsumer(Settings(max_retained_events=2), kafka_consumer=MagicMock())
    for i in range(5):
        consumer.handle_message(make_message(make_stream_event(event_id=f"e{i}")))
    assert len(consumer.get_processed_events()) == 2


def test_get_processed_events_returns_a_copy():
    consumer = make_consumer()
    consumer.handle_message(make_message(make_stream_event()))
    consumer.get_processed_events().clear()
    assert len(consumer.get_processed_events()) == 1


def test_registered_handler_runs_for_its_event_type_only():
    consumer = make_consumer()
    seen = []
    consumer.register_event_handler(EventType.CONTENT_LIKE, seen.append)
    consumer.handle_message(make_message(make_stream_event(EventType.CONTENT_LIKE, event_id="like")))
    consumer.handle_message(make_message(make_stream_event(EventType.CONTENT_SHARE, event_id="share")))
    assert [e.event_id for e in seen] == ["like"]


def test_a_failing_handler_does_not_lose_the_event_or_raise():
    consumer = make_consumer()

    def boom(event):
        raise RuntimeError("handler bug")

    consumer.register_event_handler(EventType.CONTENT_LIKE, boom)
    record = consumer.handle_message(make_message(make_stream_event(EventType.CONTENT_LIKE)))
    assert record is not None
    assert consumer.total_processed == 1


def test_start_consuming_processes_messages_until_closed():
    class FiniteConsumer:
        def __init__(self, messages, on_exhausted):
            self.messages = messages
            self.on_exhausted = on_exhausted
            self.closed = False

        def __iter__(self):
            yield from self.messages
            self.on_exhausted()

        def close(self):
            self.closed = True

    holder = {}
    kafka = FiniteConsumer(
        [make_message(make_stream_event(event_id=f"e{i}")) for i in range(3)],
        on_exhausted=lambda: holder["consumer"].close(),
    )
    consumer = make_consumer(kafka)
    holder["consumer"] = consumer

    consumer.start_consuming()

    assert consumer.total_processed == 3
    assert kafka.closed is True


def test_start_consuming_retries_after_a_kafka_error():
    class FlakyConsumer:
        def __init__(self):
            self.calls = 0

        def __iter__(self):
            self.calls += 1
            if self.calls == 1:
                raise KafkaError("transient")
            yield make_message(make_stream_event(event_id="after-error"))
            holder["consumer"].close()

        def close(self):
            pass

    holder = {}
    consumer = make_consumer(FlakyConsumer())
    holder["consumer"] = consumer
    consumer._stop.wait = lambda timeout=None: False  # do not actually sleep in the test

    consumer.start_consuming()

    assert [e["event_id"] for e in consumer.get_processed_events()] == ["after-error"]


def test_close_stops_the_loop_and_closes_kafka():
    kafka = MagicMock()
    kafka.__iter__.return_value = iter([])
    consumer = make_consumer(kafka)
    consumer.close()
    kafka.close.assert_called_once()
    consumer.start_consuming()  # returns immediately because the stop flag is set


def test_close_swallows_errors_from_kafka():
    kafka = MagicMock()
    kafka.close.side_effect = RuntimeError("already closed")
    make_consumer(kafka).close()


def test_concurrent_writers_do_not_lose_counts():
    consumer = make_consumer(max_events=10)
    message = make_message(make_stream_event())

    def worker():
        for _ in range(200):
            consumer.handle_message(message)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert consumer.total_processed == 1600
    assert len(consumer.get_processed_events()) == 10


def test_real_consumer_is_configured_from_settings(monkeypatch):
    captured = {}

    def fake_kafka_consumer(*topics, **kwargs):
        captured["topics"] = topics
        captured.update(kwargs)
        return MagicMock()

    monkeypatch.setattr("consumers.events_consumer.KafkaConsumer", fake_kafka_consumer)
    SocialStreamConsumer(Settings(topic="t", consumer_group="g", bootstrap_servers=("a:1",), auto_offset_reset="earliest"))
    assert captured["topics"] == ("t",)
    assert captured["group_id"] == "g"
    assert captured["bootstrap_servers"] == ["a:1"]
    assert captured["auto_offset_reset"] == "earliest"
    assert captured["consumer_timeout_ms"] == 1000
