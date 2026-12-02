"""Kill a Kafka broker while events are flowing and check that the cluster recovers.

Run from the backend/ directory against a running cluster, for example the 5-broker one:

    python failover_experiment.py \\
        --bootstrap localhost:9092,localhost:9093,localhost:9094,localhost:9095,localhost:9096 \\
        --partitions 15 --replication-factor 3 --min-isr 2 --rate 50

What it does:
  1. Creates a fresh test topic and records which broker leads each partition.
  2. Generates events at --rate with acks=all while it runs the rest of the steps.
  3. After --warmup seconds, kills the Docker container of one broker (by default the
     broker leading the most partitions).
  4. Polls topic metadata until every partition has a live leader again and reports
     how long the election took and which partitions moved.
  5. Keeps producing for --after seconds, then stops, restarts the broker and waits for
     all replicas to rejoin the in-sync replica set.
  6. Reads the whole topic back and checks that every event the broker acknowledged is
     present (acked events must never be lost; retries may create duplicates).

Exit code 0 means a leader was re-elected for every partition and no acked event was lost.
This script needs the `docker` CLI and permission to stop containers on this machine.
"""
import argparse
import json
import subprocess
import sys
import threading
import time
from collections import Counter
from dataclasses import asdict, dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from kafka import KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient

from config import Settings
from consumers.events_consumer import deserialize_value
from generate_events import (
    EventGenerator,
    add_cluster_arguments,
    max_ack_gap,
    settings_from_args,
)
from producers.cluster_events_producer import ClusterEventsProducer

NO_LEADER = (None, -1)


class ExperimentError(RuntimeError):
    """The experiment could not be run (as opposed to running and failing)."""


# ----- docker helpers -----------------------------------------------------

def run_cmd(args: Sequence[str], timeout: float = 60) -> str:
    result = subprocess.run(list(args), capture_output=True, text=True, timeout=timeout)
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip() or f"{args[0]} failed")
    return result.stdout.strip()


def parse_broker_id(env_text: str) -> Optional[int]:
    """Read the broker id from a container's environment (ZooKeeper or KRaft style)."""
    for line in env_text.splitlines():
        for prefix in ("KAFKA_BROKER_ID=", "KAFKA_NODE_ID="):
            if line.startswith(prefix):
                try:
                    return int(line[len(prefix):])
                except ValueError:
                    return None
    return None


def container_broker_id(container: str, run: Callable = run_cmd) -> Optional[int]:
    env = run(["docker", "inspect", "-f", "{{range .Config.Env}}{{println .}}{{end}}", container])
    return parse_broker_id(env)


def find_container_for_broker(broker_id: int, run: Callable = run_cmd) -> Optional[str]:
    for name in run(["docker", "ps", "--format", "{{.Names}}"]).splitlines():
        try:
            if container_broker_id(name.strip(), run) == broker_id:
                return name.strip()
        except RuntimeError:
            continue
    return None


# ----- cluster metadata ---------------------------------------------------

def partition_states(admin, topic: str) -> List[Dict[str, Any]]:
    info = admin.describe_topics([topic])
    parts = [
        {
            "partition": p["partition"],
            "leader": p["leader"],
            "replicas": list(p["replicas"]),
            "isr": list(p["isr"]),
        }
        for t in info
        for p in t["partitions"]
    ]
    return sorted(parts, key=lambda p: p["partition"])


def leaders_on_broker(parts: List[Dict[str, Any]], broker_id: int) -> List[int]:
    return [p["partition"] for p in parts if p["leader"] == broker_id]


def pick_victim(parts: List[Dict[str, Any]]) -> int:
    """The broker leading the most partitions (lowest id wins ties)."""
    counts = Counter(p["leader"] for p in parts if p["leader"] not in NO_LEADER)
    if not counts:
        raise ExperimentError("No partition has a leader; is the cluster healthy?")
    best = max(counts.values())
    return min(b for b, c in counts.items() if c == best)


def election_complete(parts: List[Dict[str, Any]], dead_id: int) -> bool:
    return bool(parts) and all(p["leader"] not in NO_LEADER and p["leader"] != dead_id for p in parts)


@dataclass
class ElectionResult:
    elected: bool
    seconds: Optional[float]
    moved: List[Tuple[int, int, int]] = field(default_factory=list)  # (partition, old leader, new leader)


def wait_for_election(
    admin,
    topic: str,
    dead_id: int,
    before: List[Dict[str, Any]],
    started_at: float,
    timeout: float,
    poll: float = 0.25,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> ElectionResult:
    old_leaders = {p["partition"]: p["leader"] for p in before}
    deadline = started_at + timeout
    while clock() < deadline:
        try:
            parts = partition_states(admin, topic)
        except Exception:  # metadata can fail while brokers drop out; keep polling
            sleep(poll)
            continue
        if election_complete(parts, dead_id):
            moved = [
                (p["partition"], old_leaders[p["partition"]], p["leader"])
                for p in parts
                if old_leaders.get(p["partition"]) == dead_id
            ]
            return ElectionResult(True, clock() - started_at, moved)
        sleep(poll)
    return ElectionResult(False, None)


def wait_for_isr_recovery(
    admin,
    topic: str,
    timeout: float,
    poll: float = 0.5,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> Optional[float]:
    """Seconds until every partition's ISR equals its replica set again, or None on timeout."""
    start = clock()
    while clock() - start < timeout:
        try:
            parts = partition_states(admin, topic)
            if parts and all(sorted(p["isr"]) == sorted(p["replicas"]) for p in parts):
                return clock() - start
        except Exception:
            pass
        sleep(poll)
    return None


# ----- delivery verification ---------------------------------------------

@dataclass
class DeliveryReport:
    acked: int
    consumed_unique: int
    lost: List[str]
    duplicates: int


def analyze_delivery(acked_ids: Sequence[str], consumed_ids: Sequence[str]) -> DeliveryReport:
    acked = set(acked_ids)
    consumed = set(consumed_ids)
    return DeliveryReport(
        acked=len(acked),
        consumed_unique=len(consumed),
        lost=sorted(acked - consumed),
        duplicates=len(consumed_ids) - len(consumed),
    )


def read_topic_event_ids(
    bootstrap_servers: Sequence[str],
    topic: str,
    timeout: float = 60.0,
    consumer_factory: Callable = KafkaConsumer,
    clock: Callable[[], float] = time.monotonic,
) -> List[str]:
    """Read every event id currently in the topic. Raises TimeoutError if it cannot reach the end."""
    consumer = consumer_factory(
        bootstrap_servers=list(bootstrap_servers),
        group_id=None,
        enable_auto_commit=False,
        value_deserializer=deserialize_value,
    )
    try:
        partitions = consumer.partitions_for_topic(topic) or set()
        tps = [TopicPartition(topic, p) for p in sorted(partitions)]
        consumer.assign(tps)
        consumer.seek_to_beginning(*tps)
        end_offsets = consumer.end_offsets(tps)
        ids: List[str] = []
        deadline = clock() + timeout
        while any(consumer.position(tp) < end_offsets[tp] for tp in tps):
            if clock() > deadline:
                raise TimeoutError(f"Could not read all of {topic} within {timeout}s")
            for messages in consumer.poll(timeout_ms=500).values():
                ids.extend(m.value["event_id"] for m in messages)
        return ids
    finally:
        consumer.close()


# ----- the experiment -----------------------------------------------------

@dataclass
class Environment:
    """Everything the experiment touches outside this process, injectable for tests."""

    settings: Settings
    admin: Any
    producer: Any
    run: Callable[..., str]
    read_ids: Callable[[], List[str]]
    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep


@dataclass
class ExperimentReport:
    topic: str
    killed_broker: int
    container: str
    kill_method: str
    partitions_led_by_victim: List[int]
    controller_before: Optional[int]
    controller_after: Optional[int]
    election_seconds: Optional[float]
    leader_moves: List[Tuple[int, int, int]]
    events_sent: int
    events_acked: int
    events_failed: int
    max_ack_gap_seconds: float
    restarted: bool
    isr_recovery_seconds: Optional[float]
    consumed_unique: int
    lost_events: int
    duplicate_events: int
    passed: bool
    problems: List[str] = field(default_factory=list)


def _controller_id(admin) -> Optional[int]:
    try:
        return admin.describe_cluster().get("controller_id")
    except Exception:
        return None


def run_experiment(env: Environment, args: argparse.Namespace) -> ExperimentReport:
    topic = env.settings.topic
    before = partition_states(env.admin, topic)
    if not before:
        raise ExperimentError(f"Topic {topic} has no partitions")

    if args.container and args.broker_id is None:
        victim = container_broker_id(args.container, env.run)
        if victim is None:
            raise ExperimentError(f"Could not read KAFKA_BROKER_ID from container {args.container}; pass --broker-id")
    else:
        victim = args.broker_id if args.broker_id is not None else pick_victim(before)
    container = args.container or find_container_for_broker(victim, env.run)
    if not container:
        raise ExperimentError(f"No running container has KAFKA_BROKER_ID={victim}; pass --container")

    led_by_victim = leaders_on_broker(before, victim)
    controller_before = _controller_id(env.admin)

    generator = EventGenerator(env.producer, rate=args.rate, seed=args.seed, clock=env.clock, sleep=env.sleep)
    stop = threading.Event()
    thread = threading.Thread(target=generator.run, args=(stop,), daemon=True, name="event-generator")
    thread.start()

    problems: List[str] = []
    restarted = False
    isr_recovery = None
    election = ElectionResult(False, None)
    kill_command = ["docker", "kill" if args.signal == "kill" else "stop", container]
    try:
        env.sleep(args.warmup)
        if not generator.acked_ids:
            raise ExperimentError("No event was acknowledged during warm-up; check the cluster before killing anything")

        killed_at = env.clock()
        env.run(kill_command)
        election = wait_for_election(
            env.admin, topic, victim, before, killed_at, timeout=args.election_timeout, clock=env.clock, sleep=env.sleep
        )
        remaining = args.after - (env.clock() - killed_at)
        if remaining > 0:
            env.sleep(remaining)
    finally:
        stop.set()
        thread.join(timeout=env.settings.ack_timeout_seconds + 5)

    controller_after = _controller_id(env.admin)

    if not args.no_restart:
        env.run(["docker", "start", container])
        restarted = True
        isr_recovery = wait_for_isr_recovery(env.admin, topic, timeout=args.isr_timeout, clock=env.clock, sleep=env.sleep)
        if isr_recovery is None:
            problems.append(f"Replicas did not all rejoin the ISR within {args.isr_timeout}s")

    try:
        consumed_ids = env.read_ids()
        delivery = analyze_delivery(generator.acked_ids, consumed_ids)
    except TimeoutError as exc:
        problems.append(str(exc))
        delivery = DeliveryReport(len(generator.acked_ids), 0, list(generator.acked_ids), 0)

    if not election.elected:
        problems.append(f"Not every partition had a new leader within {args.election_timeout}s")
    if delivery.lost:
        problems.append(f"{len(delivery.lost)} acknowledged events are missing from the topic")

    return ExperimentReport(
        topic=topic,
        killed_broker=victim,
        container=container,
        kill_method=" ".join(kill_command[:2]),
        partitions_led_by_victim=led_by_victim,
        controller_before=controller_before,
        controller_after=controller_after,
        election_seconds=election.seconds,
        leader_moves=election.moved,
        events_sent=len(generator.results),
        events_acked=len(generator.acked_ids),
        events_failed=len(generator.failed),
        max_ack_gap_seconds=max_ack_gap(generator.results),
        restarted=restarted,
        isr_recovery_seconds=isr_recovery,
        consumed_unique=delivery.consumed_unique,
        lost_events=len(delivery.lost),
        duplicate_events=delivery.duplicates,
        passed=not problems and election.elected and not delivery.lost,
        problems=problems,
    )


def format_report(r: ExperimentReport) -> str:
    def secs(value: Optional[float]) -> str:
        return "n/a" if value is None else f"{value:.2f}s"

    moves = ", ".join(f"p{p}: {old}->{new}" for p, old, new in r.leader_moves) or "none"
    lines = [
        f"Topic:                    {r.topic}",
        f"Killed:                   broker {r.killed_broker} (container {r.container}, `{r.kill_method}`)",
        f"Partitions it led:        {r.partitions_led_by_victim or 'none'}",
        f"Controller:               {r.controller_before} -> {r.controller_after}",
        f"Leader election:          {'completed in ' + secs(r.election_seconds) if r.election_seconds is not None else 'NOT completed'}",
        f"Leader moves:             {moves}",
        f"Events sent/acked/failed: {r.events_sent} / {r.events_acked} / {r.events_failed}",
        f"Longest gap between acks: {secs(r.max_ack_gap_seconds)}",
        f"Broker restarted:         {r.restarted}; ISR fully recovered in {secs(r.isr_recovery_seconds)}",
        f"Read back from topic:     {r.consumed_unique} unique events, {r.duplicate_events} duplicates",
        f"Acked events lost:        {r.lost_events}",
        f"RESULT:                   {'PASS' if r.passed else 'FAIL'}",
    ]
    lines.extend(f"  - {problem}" for problem in r.problems)
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Kill a Kafka broker under load and verify leader election and zero acked-event loss."
    )
    add_cluster_arguments(parser)
    parser.set_defaults(topic=f"failover-test-{int(time.time())}")
    parser.add_argument("--rate", type=float, default=50.0, help="Events per second (default 50)")
    parser.add_argument("--warmup", type=float, default=10.0, help="Seconds of traffic before the kill (default 10)")
    parser.add_argument("--after", type=float, default=20.0, help="Seconds to keep producing after the kill (default 20)")
    parser.add_argument("--container", help="Docker container to kill (default: the container of the broker leading the most partitions)")
    parser.add_argument("--broker-id", type=int, help="Broker id to kill (default: the broker leading the most partitions)")
    parser.add_argument("--signal", choices=("kill", "stop"), default="kill",
                        help="kill = docker kill (abrupt crash, default); stop = docker stop (graceful shutdown)")
    parser.add_argument("--no-restart", action="store_true", help="Leave the broker down at the end")
    parser.add_argument("--election-timeout", type=float, default=60.0)
    parser.add_argument("--isr-timeout", type=float, default=120.0)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--report", help="Also write the results as JSON to this path")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    settings = settings_from_args(args)
    bootstrap = list(settings.bootstrap_servers)
    producer = ClusterEventsProducer(settings)  # also creates the topic
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    env = Environment(
        settings=settings,
        admin=admin,
        producer=producer,
        run=run_cmd,
        read_ids=lambda: read_topic_event_ids(bootstrap, settings.topic),
    )
    try:
        report = run_experiment(env, args)
    except ExperimentError as exc:
        print(f"Experiment could not run: {exc}", file=sys.stderr)
        return 2
    finally:
        producer.close()
        admin.close()
    print(format_report(report))
    if args.report:
        with open(args.report, "w") as handle:
            json.dump(asdict(report), handle, indent=2)
    return 0 if report.passed else 1


if __name__ == "__main__":
    sys.exit(main())
