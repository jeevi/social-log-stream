import json
from unittest.mock import MagicMock

import pytest
from kafka.errors import KafkaTimeoutError, TopicAlreadyExistsError

from config import Settings
from models.events import EventType
from producers.base import BaseEventProducer, ProduceError, serialize_key, serialize_value
from producers.cluster_events_producer import ClusterEventsProducer, ensure_topic
from producers.events_producer import SINGLE_BROKER_TOPIC, SocialStreamProducer
from tests.conftest import BASE_TIME, make_stream_event


def test_serializers_produce_utf8_bytes():
    assert serialize_key("user-é") == "user-é".encode("utf-8")
    assert json.loads(serialize_value({"a": 1}).decode("utf-8")) == {"a": 1}


class TestBaseEventProducer:
    def test_sends_keyed_by_user_and_waits_for_ack(self):
        kafka = MagicMock()
        producer = BaseEventProducer(kafka, "topic-x", ack_timeout=3.0)
        event = make_stream_event(EventType.CONTENT_LIKE, {"post_id": "p"}, user_id="user-7")

        assert producer.produce_event(event) == "e1"

        kafka.send.assert_called_once()
        args, kwargs = kafka.send.call_args
        assert args == ("topic-x",)
        assert kwargs["key"] == "user-7"
        assert kwargs["value"]["event_type"] == "content_like"
        kafka.send.return_value.get.assert_called_once_with(timeout=3.0)

    def test_payload_is_json_serializable(self):
        kafka = MagicMock()
        BaseEventProducer(kafka, "t").produce_event(make_stream_event())
        json.dumps(kafka.send.call_args.kwargs["value"])

    def test_timestamp_is_restamped_at_send_time(self):
        kafka = MagicMock()
        BaseEventProducer(kafka, "t").produce_event(make_stream_event(seconds=0))
        assert kafka.send.call_args.kwargs["value"]["timestamp"] != BASE_TIME.isoformat()

    def test_does_not_mutate_the_callers_event(self):
        kafka = MagicMock()
        event = make_stream_event()
        BaseEventProducer(kafka, "t").produce_event(event)
        assert event.timestamp == BASE_TIME

    def test_wait_for_ack_false_skips_the_blocking_get(self):
        kafka = MagicMock()
        BaseEventProducer(kafka, "t").produce_event(make_stream_event(), wait_for_ack=False)
        kafka.send.return_value.get.assert_not_called()

    def test_failed_ack_raises_produce_error(self):
        kafka = MagicMock()
        kafka.send.return_value.get.side_effect = KafkaTimeoutError("no ack")
        with pytest.raises(ProduceError, match="e1"):
            BaseEventProducer(kafka, "t").produce_event(make_stream_event())

    def test_send_failure_raises_produce_error(self):
        kafka = MagicMock()
        kafka.send.side_effect = KafkaTimeoutError("metadata timeout")
        with pytest.raises(ProduceError):
            BaseEventProducer(kafka, "t").produce_event(make_stream_event())

    def test_close_flushes_before_closing(self):
        kafka = MagicMock()
        BaseEventProducer(kafka, "t").close()
        assert [c[0] for c in kafka.method_calls] == ["flush", "close"]

    def test_close_still_closes_if_flush_fails(self):
        kafka = MagicMock()
        kafka.flush.side_effect = RuntimeError("boom")
        with pytest.raises(RuntimeError):
            BaseEventProducer(kafka, "t").close()
        kafka.close.assert_called_once()


class TestEnsureTopic:
    def settings(self):
        return Settings(topic="events", partitions=9, replication_factor=3, min_insync_replicas=2,
                        bootstrap_servers=("h1:1", "h2:2"))

    def test_creates_missing_topic_with_replication_and_min_isr(self):
        admin = MagicMock()
        admin.list_topics.return_value = ["other"]
        factory = MagicMock(return_value=admin)

        assert ensure_topic(self.settings(), admin_factory=factory) is True

        factory.assert_called_once_with(bootstrap_servers=["h1:1", "h2:2"])
        (topics,), _ = admin.create_topics.call_args
        topic = topics[0]
        assert topic.name == "events"
        assert topic.num_partitions == 9
        assert topic.replication_factor == 3
        assert topic.topic_configs == {"min.insync.replicas": "2"}
        admin.close.assert_called_once()

    def test_existing_topic_is_left_alone(self):
        admin = MagicMock()
        admin.list_topics.return_value = ["events"]
        assert ensure_topic(self.settings(), admin_factory=MagicMock(return_value=admin)) is False
        admin.create_topics.assert_not_called()
        admin.close.assert_called_once()

    def test_losing_a_creation_race_is_not_an_error(self):
        admin = MagicMock()
        admin.list_topics.return_value = []
        admin.create_topics.side_effect = TopicAlreadyExistsError()
        assert ensure_topic(self.settings(), admin_factory=MagicMock(return_value=admin)) is False
        admin.close.assert_called_once()

    def test_other_errors_propagate_and_the_admin_is_closed(self):
        admin = MagicMock()
        admin.list_topics.return_value = []
        admin.create_topics.side_effect = RuntimeError("not enough brokers")
        with pytest.raises(RuntimeError, match="not enough brokers"):
            ensure_topic(self.settings(), admin_factory=MagicMock(return_value=admin))
        admin.close.assert_called_once()


class TestClusterEventsProducer:
    def test_uses_the_configured_topic_and_ensures_it_exists(self):
        ensure = MagicMock()
        settings = Settings(topic="my-topic")
        producer = ClusterEventsProducer(settings, kafka_producer=MagicMock(), ensure_topic_fn=ensure)
        ensure.assert_called_once_with(settings)
        assert producer.topic == "my-topic"

    def test_ensure_can_be_skipped(self):
        ClusterEventsProducer(Settings(), kafka_producer=MagicMock(), ensure_topic_fn=None)

    def test_topic_is_ensured_before_the_producer_is_built(self, monkeypatch):
        order = []
        monkeypatch.setattr("producers.cluster_events_producer.build_kafka_producer",
                            lambda s: order.append("build") or MagicMock())
        ClusterEventsProducer(Settings(), ensure_topic_fn=lambda s: order.append("ensure"))
        assert order == ["ensure", "build"]

    def test_real_producer_is_configured_for_durability(self, monkeypatch):
        captured = {}
        monkeypatch.setattr("producers.cluster_events_producer.KafkaProducer",
                            lambda **kwargs: captured.update(kwargs) or MagicMock())
        ClusterEventsProducer(Settings(bootstrap_servers=("a:1", "b:2")), ensure_topic_fn=None)
        assert captured["acks"] == "all"
        assert captured["retries"] == 10
        assert captured["max_in_flight_requests_per_connection"] == 1
        assert captured["bootstrap_servers"] == ["a:1", "b:2"]


class TestSingleBrokerProducer:
    def test_uses_the_single_broker_topic(self):
        producer = SocialStreamProducer(Settings(), kafka_producer=MagicMock())
        assert producer.topic == SINGLE_BROKER_TOPIC

    def test_produces_through_the_shared_logic(self):
        kafka = MagicMock()
        SocialStreamProducer(Settings(), kafka_producer=kafka).produce_event(make_stream_event())
        assert kafka.send.call_args.args == (SINGLE_BROKER_TOPIC,)
