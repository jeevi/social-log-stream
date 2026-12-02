import random
import threading
from unittest.mock import MagicMock

import pytest

from config import Settings
from generate_events import (
    EventGenerator,
    SendResult,
    build_parser,
    main,
    make_event,
    max_ack_gap,
    settings_from_args,
)
from models.events import EventType, StreamEvent
from producers.base import ProduceError


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


class RecordingProducer:
    def __init__(self, fail_seqs=()):
        self.events = []
        self.fail_seqs = set(fail_seqs)

    def produce_event(self, event):
        if event.data["seq"] in self.fail_seqs:
            raise ProduceError("no ack")
        self.events.append(event)
        return event.event_id


def test_make_event_is_deterministic_for_a_seed():
    a = [make_event(i, random.Random(7), []) for i in range(5)]
    b = [make_event(i, random.Random(7), []) for i in range(5)]
    assert [e.event_id for e in a] == [e.event_id for e in b]
    assert [e.event_type for e in a] == [e.event_type for e in b]


def test_events_are_valid_and_carry_a_sequence_number():
    rng, posts = random.Random(1), []
    events = [make_event(i, rng, posts) for i in range(200)]
    assert all(isinstance(e, StreamEvent) for e in events)
    assert [e.data["seq"] for e in events] == list(range(200))
    assert len({e.event_id for e in events}) == 200


def test_the_mix_covers_every_event_type():
    rng, posts = random.Random(3), []
    types = {make_event(i, rng, posts).event_type for i in range(500)}
    assert types == {
        EventType.CONTENT_CREATION, EventType.CONTENT_LIKE, EventType.CONTENT_COMMENT,
        EventType.CONTENT_SHARE, EventType.USER_REGISTRATION,
    }


def test_interactions_reference_posts_that_were_created_first():
    rng, posts = random.Random(5), []
    created = set()
    for i in range(300):
        event = make_event(i, rng, posts)
        if event.event_type == EventType.CONTENT_CREATION:
            created.add(event.data["post_id"])
        elif event.event_type in (EventType.CONTENT_LIKE, EventType.CONTENT_COMMENT, EventType.CONTENT_SHARE):
            assert event.data["post_id"] in created


def test_the_first_interaction_becomes_a_post_when_no_posts_exist():
    rng = random.Random(0)
    rng.choices = lambda population, weights: [EventType.CONTENT_LIKE]
    event = make_event(0, rng, [])
    assert event.event_type == EventType.CONTENT_CREATION


def test_registration_events_have_the_expected_shape():
    rng = random.Random(0)
    rng.choices = lambda population, weights: [EventType.USER_REGISTRATION]
    event = make_event(4, rng, [])
    assert event.data["email"] == "user4@example.com"
    assert event.data["user_id"] == event.user_id


def test_generator_records_acks_in_order_at_the_requested_rate():
    clock = FakeClock()
    producer = RecordingProducer()
    generator = EventGenerator(producer, rate=10, seed=1, clock=clock, sleep=clock.sleep)

    generator.run(threading.Event(), max_events=5)

    assert [r.seq for r in generator.results] == [0, 1, 2, 3, 4]
    assert all(r.acked for r in generator.results)
    assert len(producer.events) == 5
    assert generator.acked_ids == [e.event_id for e in producer.events]
    assert clock.now == pytest.approx(0.4)  # events at 0.0, 0.1, ..., 0.4 seconds


def test_failed_sends_are_recorded_and_the_run_continues():
    clock = FakeClock()
    generator = EventGenerator(RecordingProducer(fail_seqs={1, 3}), rate=100, clock=clock, sleep=clock.sleep)

    generator.run(threading.Event(), max_events=5)

    assert [r.seq for r in generator.failed] == [1, 3]
    assert all(r.error == "no ack" for r in generator.failed)
    assert len(generator.acked_ids) == 3


def test_run_stops_when_the_stop_event_is_set():
    clock = FakeClock()
    stop = threading.Event()
    seen = []

    class StoppingProducer:
        def produce_event(self, event):
            seen.append(event)
            if len(seen) == 3:
                stop.set()

    EventGenerator(StoppingProducer(), rate=50, clock=clock, sleep=clock.sleep).run(stop)
    assert len(seen) == 3


def test_run_stops_after_the_duration():
    clock = FakeClock()
    generator = EventGenerator(RecordingProducer(), rate=10, clock=clock, sleep=clock.sleep)
    generator.run(threading.Event(), duration=1.0)
    assert len(generator.results) == 10


def test_a_slow_producer_does_not_cause_a_burst_of_catch_up_sleeps():
    clock = FakeClock()

    class SlowProducer:
        def produce_event(self, event):
            clock.now += 0.5  # slower than the 0.1s interval

    generator = EventGenerator(SlowProducer(), rate=10, clock=clock, sleep=clock.sleep)
    generator.run(threading.Event(), max_events=3)
    assert clock.sleeps == [] or all(s > 0 for s in clock.sleeps)


@pytest.mark.parametrize("rate", [0, -5])
def test_rate_must_be_positive(rate):
    with pytest.raises(ValueError):
        EventGenerator(MagicMock(), rate=rate)


def test_max_ack_gap_finds_the_longest_pause():
    results = [SendResult(i, str(i), 0.0, acked_at=t) for i, t in enumerate([1.0, 1.1, 1.2, 4.2, 4.3])]
    results.append(SendResult(9, "failed", 0.0, error="x"))
    assert max_ack_gap(results) == pytest.approx(3.0)


def test_max_ack_gap_with_fewer_than_two_acks_is_zero():
    assert max_ack_gap([]) == 0.0
    assert max_ack_gap([SendResult(0, "a", 0.0, acked_at=1.0)]) == 0.0


def test_cli_arguments_become_settings():
    args = build_parser().parse_args(
        ["--bootstrap", "a:1, b:2", "--topic", "t", "--partitions", "12", "--replication-factor", "5", "--min-isr", "3"]
    )
    settings = settings_from_args(args)
    assert settings.bootstrap_servers == ("a:1", "b:2")
    assert (settings.topic, settings.partitions, settings.replication_factor, settings.min_insync_replicas) == ("t", 12, 5, 3)


def test_cli_defaults_match_the_application_defaults():
    settings = settings_from_args(build_parser().parse_args([]))
    assert settings == Settings(
        bootstrap_servers=settings.bootstrap_servers,
        topic=Settings().topic,
    )


def test_main_reports_success_and_closes_the_producer(monkeypatch, capsys):
    producer = MagicMock()
    monkeypatch.setattr("generate_events.ClusterEventsProducer", lambda settings: producer)
    assert main(["--rate", "1000", "--count", "5"]) == 0
    assert producer.produce_event.call_count == 5
    producer.close.assert_called_once()
    assert "5 acked, 0 failed" in capsys.readouterr().out


def test_main_exits_nonzero_when_sends_fail(monkeypatch, capsys):
    producer = MagicMock()
    producer.produce_event.side_effect = ProduceError("no ack")
    monkeypatch.setattr("generate_events.ClusterEventsProducer", lambda settings: producer)
    assert main(["--rate", "1000", "--count", "3"]) == 1
    assert "0 acked, 3 failed" in capsys.readouterr().out
