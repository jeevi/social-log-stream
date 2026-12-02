import json
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import failover_experiment as fx
from config import Settings
from producers.base import ProduceError
from failover_experiment import (
    DeliveryReport,
    Environment,
    ExperimentError,
    analyze_delivery,
    build_parser,
    container_broker_id,
    election_complete,
    find_container_for_broker,
    format_report,
    leaders_on_broker,
    parse_broker_id,
    partition_states,
    pick_victim,
    read_topic_event_ids,
    run_experiment,
    wait_for_election,
    wait_for_isr_recovery,
)


def parts(*rows):
    return [{"partition": p, "leader": leader, "replicas": r, "isr": i} for p, leader, r, i in rows]


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


# ----- docker helpers -----------------------------------------------------------

@pytest.mark.parametrize("env,expected", [
    ("PATH=/bin\nKAFKA_BROKER_ID=4\nOTHER=1", 4),
    ("KAFKA_NODE_ID=2", 2),
    ("PATH=/bin", None),
    ("KAFKA_BROKER_ID=abc", None),
    ("", None),
])
def test_parse_broker_id(env, expected):
    assert parse_broker_id(env) == expected


def fake_docker(containers):
    """containers: {name: broker_id}. Mimics `docker ps` and `docker inspect`."""
    def run(args, timeout=60):
        if args[:2] == ["docker", "ps"]:
            return "\n".join(containers)
        if args[:2] == ["docker", "inspect"]:
            name = args[-1]
            if name not in containers:
                raise RuntimeError(f"No such object: {name}")
            return f"PATH=/bin\nKAFKA_BROKER_ID={containers[name]}"
        raise AssertionError(f"unexpected command {args}")
    return run


def test_container_broker_id_reads_the_environment():
    assert container_broker_id("kafka-3", fake_docker({"kafka-3": 3})) == 3


def test_find_container_for_broker_matches_by_broker_id_not_name():
    run = fake_docker({"zookeeper": None, "weird-name-a": 1, "weird-name-b": 2})
    assert find_container_for_broker(2, run) == "weird-name-b"


def test_find_container_for_broker_returns_none_when_missing():
    assert find_container_for_broker(9, fake_docker({"a": 1})) is None


def test_find_container_skips_containers_that_cannot_be_inspected():
    def run(args, timeout=60):
        if args[:2] == ["docker", "ps"]:
            return "gone\nkafka-1"
        if args[-1] == "gone":
            raise RuntimeError("No such object")
        return "KAFKA_BROKER_ID=1"
    assert find_container_for_broker(1, run) == "kafka-1"


# ----- metadata helpers --------------------------------------------------------------

def test_partition_states_normalizes_and_sorts():
    admin = MagicMock()
    admin.describe_topics.return_value = [{"partitions": [
        {"partition": 1, "leader": 2, "replicas": (2, 3), "isr": (2,), "extra": "ignored"},
        {"partition": 0, "leader": 1, "replicas": (1, 2), "isr": (1, 2)},
    ]}]
    assert partition_states(admin, "t") == parts((0, 1, [1, 2], [1, 2]), (1, 2, [2, 3], [2]))
    admin.describe_topics.assert_called_once_with(["t"])


def test_leaders_on_broker():
    states = parts((0, 1, [1, 2], [1, 2]), (1, 2, [2, 1], [2, 1]), (2, 1, [1, 3], [1, 3]))
    assert leaders_on_broker(states, 1) == [0, 2]
    assert leaders_on_broker(states, 9) == []


def test_pick_victim_prefers_the_broker_leading_most_partitions():
    states = parts((0, 2, [2], [2]), (1, 2, [2], [2]), (2, 3, [3], [3]), (3, 1, [1], [1]))
    assert pick_victim(states) == 2


def test_pick_victim_breaks_ties_with_the_lowest_id():
    states = parts((0, 3, [3], [3]), (1, 2, [2], [2]))
    assert pick_victim(states) == 2


def test_pick_victim_ignores_partitions_without_a_leader():
    states = parts((0, -1, [1], []), (1, None, [1], []), (2, 4, [4], [4]))
    assert pick_victim(states) == 4


def test_pick_victim_needs_at_least_one_leader():
    with pytest.raises(ExperimentError):
        pick_victim(parts((0, -1, [1], [])))


@pytest.mark.parametrize("states,expected", [
    (parts((0, 2, [1, 2], [2]), (1, 3, [1, 3], [3])), True),
    (parts((0, 1, [1, 2], [1, 2])), False),     # still led by the dead broker
    (parts((0, -1, [1, 2], [2])), False),        # election in progress
    (parts((0, None, [1, 2], [2])), False),
    ([], False),
])
def test_election_complete(states, expected):
    assert election_complete(states, dead_id=1) is expected


# ----- waiting for election and recovery ---------------------------------------------------

class ScriptedAdmin:
    """describe_topics returns each scripted state in turn, repeating the last one."""

    def __init__(self, *states):
        self.states = list(states)
        self.calls = 0

    def describe_topics(self, topics):
        item = self.states[min(self.calls, len(self.states) - 1)]
        self.calls += 1
        if isinstance(item, Exception):
            raise item
        return [{"partitions": [dict(p) for p in item]}]


def test_wait_for_election_measures_time_and_reports_moved_partitions():
    before = parts((0, 1, [1, 2], [1, 2]), (1, 2, [2, 3], [2, 3]), (2, 1, [1, 3], [1, 3]))
    admin = ScriptedAdmin(
        before,
        parts((0, -1, [1, 2], [2]), (1, 2, [2, 3], [2, 3]), (2, -1, [1, 3], [3])),
        parts((0, 2, [1, 2], [2]), (1, 2, [2, 3], [2, 3]), (2, 3, [1, 3], [3])),
    )
    clock = FakeClock()
    result = wait_for_election(admin, "t", 1, before, started_at=0.0, timeout=30, poll=0.5, clock=clock, sleep=clock.sleep)
    assert result.elected is True
    assert result.seconds == pytest.approx(1.0)
    assert result.moved == [(0, 1, 2), (2, 1, 3)]


def test_wait_for_election_times_out_when_no_new_leader_appears():
    before = parts((0, 1, [1, 2], [1, 2]))
    admin = ScriptedAdmin(parts((0, -1, [1, 2], [2])))
    clock = FakeClock()
    result = wait_for_election(admin, "t", 1, before, started_at=0.0, timeout=5, poll=1.0, clock=clock, sleep=clock.sleep)
    assert result.elected is False
    assert result.seconds is None


def test_wait_for_election_keeps_polling_through_metadata_errors():
    before = parts((0, 1, [1, 2], [1, 2]))
    admin = ScriptedAdmin(RuntimeError("broker gone"), RuntimeError("still gone"), parts((0, 2, [1, 2], [2])))
    clock = FakeClock()
    result = wait_for_election(admin, "t", 1, before, started_at=0.0, timeout=10, poll=0.5, clock=clock, sleep=clock.sleep)
    assert result.elected is True


def test_wait_for_election_counts_from_the_kill_time():
    before = parts((0, 1, [1, 2], [1, 2]))
    admin = ScriptedAdmin(parts((0, 2, [1, 2], [2])))
    clock = FakeClock()
    clock.now = 100.0
    result = wait_for_election(admin, "t", 1, before, started_at=99.0, timeout=10, clock=clock, sleep=clock.sleep)
    assert result.seconds == pytest.approx(1.0)


def test_wait_for_isr_recovery_returns_the_elapsed_time():
    admin = ScriptedAdmin(
        parts((0, 2, [1, 2], [2])),
        parts((0, 2, [1, 2], [2, 1])),
    )
    clock = FakeClock()
    assert wait_for_isr_recovery(admin, "t", timeout=10, poll=1.0, clock=clock, sleep=clock.sleep) == pytest.approx(1.0)


def test_wait_for_isr_recovery_times_out():
    admin = ScriptedAdmin(parts((0, 2, [1, 2], [2])))
    clock = FakeClock()
    assert wait_for_isr_recovery(admin, "t", timeout=3, poll=1.0, clock=clock, sleep=clock.sleep) is None


# ----- delivery analysis ---------------------------------------------------------------------

def test_analyze_delivery_finds_lost_events_and_duplicates():
    report = analyze_delivery(["a", "b", "c"], ["a", "a", "c", "extra"])
    assert report == DeliveryReport(acked=3, consumed_unique=3, lost=["b"], duplicates=1)


def test_analyze_delivery_with_everything_present():
    assert analyze_delivery(["a", "b"], ["b", "a"]).lost == []


def test_unacked_events_that_still_landed_are_not_errors():
    report = analyze_delivery(["a"], ["a", "written-but-ack-lost"])
    assert report.lost == []


class FakeKafkaReader:
    def __init__(self, batches, end_offset, timeout_never_finishes=False):
        self.batches = list(batches)
        self.end_offset = end_offset
        self.position_value = 0
        self.never = timeout_never_finishes
        self.closed = False
        self.assigned = None

    def partitions_for_topic(self, topic):
        return {0}

    def assign(self, tps):
        self.assigned = tps

    def seek_to_beginning(self, *tps):
        pass

    def end_offsets(self, tps):
        return {tp: self.end_offset for tp in tps}

    def position(self, tp):
        return self.position_value

    def poll(self, timeout_ms=0):
        if self.never or not self.batches:
            return {}
        batch = self.batches.pop(0)
        self.position_value += len(batch)
        return {"tp": [SimpleNamespace(value={"event_id": i}) for i in batch]}

    def close(self):
        self.closed = True


def test_read_topic_event_ids_reads_to_the_end():
    reader = FakeKafkaReader([["a", "b"], ["c"]], end_offset=3)
    ids = read_topic_event_ids(["h:1"], "t", consumer_factory=lambda **kw: reader)
    assert ids == ["a", "b", "c"]
    assert reader.closed is True
    assert [tp.partition for tp in reader.assigned] == [0]


def test_read_topic_event_ids_raises_instead_of_reporting_false_loss():
    reader = FakeKafkaReader([], end_offset=5, timeout_never_finishes=True)
    clock = FakeClock()

    def ticking_clock():
        clock.now += 1
        return clock.now

    with pytest.raises(TimeoutError):
        read_topic_event_ids(["h:1"], "t", timeout=3, consumer_factory=lambda **kw: reader, clock=ticking_clock)
    assert reader.closed is True


def test_read_topic_event_ids_of_an_empty_topic():
    reader = FakeKafkaReader([], end_offset=0)
    assert read_topic_event_ids(["h:1"], "t", consumer_factory=lambda **kw: reader) == []


# ----- the whole experiment against a fake cluster -------------------------------------------------

class FakeCluster:
    """A tiny in-memory stand-in for a Kafka cluster plus the docker commands used to break it."""

    def __init__(self, brokers=(1, 2, 3, 4, 5), partitions=10, elect_after_polls=2, never_elect=False,
                 drop_acked_event=False):
        self.brokers = list(brokers)
        self.containers = {f"kafka-{b}": b for b in brokers}
        self.dead = set()
        self.commands = []
        self.stored_ids = []
        self.elect_after_polls = elect_after_polls
        self.never_elect = never_elect
        self.drop_acked_event = drop_acked_event
        self.polls_since_kill = None
        self.partition_count = partitions

    # docker -----------------------------------------------------------
    def run(self, args, timeout=60):
        self.commands.append(list(args))
        if args[:2] == ["docker", "ps"]:
            return "\n".join(self.containers)
        if args[:2] == ["docker", "inspect"]:
            return f"KAFKA_BROKER_ID={self.containers[args[-1]]}"
        if args[:2] in (["docker", "kill"], ["docker", "stop"]):
            self.dead.add(self.containers[args[-1]])
            self.polls_since_kill = 0
            return ""
        if args[:2] == ["docker", "start"]:
            self.dead.discard(self.containers[args[-1]])
            return ""
        raise AssertionError(args)

    # cluster ---------------------------------------------------------
    def _leader(self, partition):
        return self.brokers[partition % len(self.brokers)]

    def describe_topics(self, topics):
        out = []
        electing = self.polls_since_kill is not None and (
            self.never_elect or self.polls_since_kill < self.elect_after_polls)
        for p in range(self.partition_count):
            replicas = [self.brokers[(p + i) % len(self.brokers)] for i in range(3)]
            leader = self._leader(p)
            isr = [r for r in replicas if r not in self.dead]
            if leader in self.dead:
                leader = -1 if electing else isr[0]
            out.append({"partition": p, "leader": leader, "replicas": replicas, "isr": isr})
        if self.polls_since_kill is not None and self.dead:
            self.polls_since_kill += 1
        return [{"partitions": out}]

    def describe_cluster(self):
        return {"controller_id": next(b for b in self.brokers if b not in self.dead)}

    def close(self):
        pass

    # producer ----------------------------------------------------------
    def produce_event(self, event, wait_for_ack=True):
        self.stored_ids.append(event.event_id)
        return event.event_id

    def read_ids(self):
        ids = list(self.stored_ids)
        if self.drop_acked_event and ids:
            ids.pop(len(ids) // 2)
        return ids


def experiment_args(*extra):
    return build_parser().parse_args(
        ["--rate", "300", "--warmup", "0.2", "--after", "0.2", "--election-timeout", "5", "--isr-timeout", "5", *extra]
    )


def make_env(cluster, **overrides):
    values = dict(
        settings=Settings(topic="exp-topic", ack_timeout_seconds=0.1),
        admin=cluster,
        producer=cluster,
        run=cluster.run,
        read_ids=cluster.read_ids,
    )
    values.update(overrides)
    return Environment(**values)


def test_experiment_passes_when_leaders_move_and_nothing_is_lost():
    cluster = FakeCluster()
    report = run_experiment(make_env(cluster), experiment_args())

    assert report.passed is True
    assert report.problems == []
    assert report.election_seconds is not None
    assert report.killed_broker in cluster.brokers
    assert report.leader_moves and all(old == report.killed_broker for _, old, _ in report.leader_moves)
    assert all(new != report.killed_broker for _, _, new in report.leader_moves)
    assert report.events_acked == report.events_sent > 0
    assert report.events_failed == 0
    assert report.lost_events == 0
    assert report.restarted is True
    assert report.isr_recovery_seconds is not None
    assert report.controller_before is not None
    assert cluster.dead == set()  # restarted at the end


def test_experiment_kills_the_container_of_the_broker_leading_the_most_partitions():
    cluster = FakeCluster(brokers=(1, 2, 3), partitions=7)  # broker 1 leads partitions 0, 3, 6
    report = run_experiment(make_env(cluster), experiment_args())
    assert report.killed_broker == 1
    assert report.container == "kafka-1"
    assert ["docker", "kill", "kafka-1"] in cluster.commands


def test_experiment_honours_an_explicit_container():
    cluster = FakeCluster()
    report = run_experiment(make_env(cluster), experiment_args("--container", "kafka-4"))
    assert (report.killed_broker, report.container) == (4, "kafka-4")


def test_experiment_honours_an_explicit_broker_id():
    cluster = FakeCluster()
    report = run_experiment(make_env(cluster), experiment_args("--broker-id", "5"))
    assert (report.killed_broker, report.container) == (5, "kafka-5")


def test_graceful_stop_uses_docker_stop():
    cluster = FakeCluster()
    report = run_experiment(make_env(cluster), experiment_args("--signal", "stop"))
    assert report.kill_method == "docker stop"
    assert any(c[:2] == ["docker", "stop"] for c in cluster.commands)


def test_no_restart_leaves_the_broker_down():
    cluster = FakeCluster()
    report = run_experiment(make_env(cluster), experiment_args("--no-restart"))
    assert report.restarted is False
    assert report.isr_recovery_seconds is None
    assert len(cluster.dead) == 1
    assert not any(c[:2] == ["docker", "start"] for c in cluster.commands)


def test_experiment_fails_when_a_partition_never_gets_a_new_leader():
    cluster = FakeCluster(never_elect=True)
    args = experiment_args("--election-timeout", "0.5")
    report = run_experiment(make_env(cluster), args)
    assert report.passed is False
    assert report.election_seconds is None
    assert any("new leader" in p for p in report.problems)


def test_experiment_fails_when_an_acked_event_is_missing_from_the_topic():
    cluster = FakeCluster(drop_acked_event=True)
    report = run_experiment(make_env(cluster), experiment_args())
    assert report.passed is False
    assert report.lost_events == 1
    assert any("missing" in p for p in report.problems)


def test_experiment_reports_an_unreadable_topic_as_a_problem():
    cluster = FakeCluster()

    def unreadable():
        raise TimeoutError("could not read topic")

    report = run_experiment(make_env(cluster, read_ids=unreadable), experiment_args())
    assert report.passed is False
    assert any("could not read topic" in p for p in report.problems)


def test_experiment_refuses_to_kill_anything_if_nothing_was_acked_in_warmup():
    cluster = FakeCluster()
    cluster.produce_event = MagicMock(side_effect=ProduceError("down"))
    with pytest.raises(ExperimentError, match="warm-up"):
        run_experiment(make_env(cluster, producer=cluster), experiment_args())
    assert not any(c[:2] in (["docker", "kill"], ["docker", "stop"]) for c in cluster.commands)


def test_experiment_needs_a_container_it_can_find():
    cluster = FakeCluster()
    cluster.containers = {}  # nothing running
    with pytest.raises(ExperimentError, match="--container"):
        run_experiment(make_env(cluster), experiment_args())


def test_experiment_needs_the_topic_to_exist():
    cluster = FakeCluster(partitions=0)
    with pytest.raises(ExperimentError, match="no partitions"):
        run_experiment(make_env(cluster), experiment_args())


def test_format_report_shows_the_verdict_and_problems():
    cluster = FakeCluster(drop_acked_event=True)
    text = format_report(run_experiment(make_env(cluster), experiment_args()))
    assert "RESULT:" in text and "FAIL" in text
    assert "Acked events lost:        1" in text
    ok = format_report(run_experiment(make_env(FakeCluster()), experiment_args()))
    assert "PASS" in ok and "completed in" in ok


# ----- command line -----------------------------------------------------------------------------------

def test_default_topic_is_unique_per_invocation_name():
    args = build_parser().parse_args([])
    assert args.topic.startswith("failover-test-")


def test_main_runs_the_experiment_and_writes_a_json_report(monkeypatch, tmp_path, capsys):
    cluster = FakeCluster()
    monkeypatch.setattr(fx, "ClusterEventsProducer", lambda settings: cluster)
    monkeypatch.setattr(fx, "KafkaAdminClient", lambda **kw: cluster)
    monkeypatch.setattr(fx, "read_topic_event_ids", lambda *a, **kw: cluster.read_ids())
    monkeypatch.setattr(fx, "run_cmd", cluster.run)
    report_path = tmp_path / "report.json"

    code = fx.main(["--rate", "300", "--warmup", "0.2", "--after", "0.2", "--report", str(report_path), "--topic", "x"])

    assert code == 0
    assert "PASS" in capsys.readouterr().out
    data = json.loads(report_path.read_text())
    assert data["passed"] is True and data["topic"] == "x"


def test_main_returns_1_on_a_failed_experiment(monkeypatch, capsys):
    cluster = FakeCluster(drop_acked_event=True)
    monkeypatch.setattr(fx, "ClusterEventsProducer", lambda settings: cluster)
    monkeypatch.setattr(fx, "KafkaAdminClient", lambda **kw: cluster)
    monkeypatch.setattr(fx, "read_topic_event_ids", lambda *a, **kw: cluster.read_ids())
    monkeypatch.setattr(fx, "run_cmd", cluster.run)
    assert fx.main(["--rate", "300", "--warmup", "0.2", "--after", "0.2"]) == 1


def test_main_returns_2_when_the_experiment_cannot_run(monkeypatch, capsys):
    cluster = FakeCluster(partitions=0)
    monkeypatch.setattr(fx, "ClusterEventsProducer", lambda settings: cluster)
    monkeypatch.setattr(fx, "KafkaAdminClient", lambda **kw: cluster)
    assert fx.main([]) == 2
    assert "could not run" in capsys.readouterr().err
