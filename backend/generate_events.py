"""Generate a steady stream of random StreamSocial events into Kafka.

Run from the backend/ directory:

    python generate_events.py --rate 50 --duration 30
    python generate_events.py --bootstrap localhost:9092,localhost:9093 --count 1000

Every event carries a sequence number in ``data["seq"]`` so a consumer can check
for gaps. Each send waits for the broker acknowledgement, so the summary only
counts an event as acked once Kafka confirmed it.
"""
import argparse
import random
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Callable, List, Optional

from config import Settings
from models.events import EventType, StreamEvent
from producers.base import ProduceError
from producers.cluster_events_producer import ClusterEventsProducer

# (event type, relative weight)
EVENT_MIX = (
    (EventType.CONTENT_CREATION, 20),
    (EventType.CONTENT_LIKE, 35),
    (EventType.CONTENT_COMMENT, 15),
    (EventType.CONTENT_SHARE, 10),
    (EventType.USER_REGISTRATION, 20),
)
COMMENTS = ("Nice!", "Love this", "Interesting take", "Agreed", "Thanks for sharing")


def make_event(seq: int, rng: random.Random, post_ids: List[str]) -> StreamEvent:
    """Build one random event. Likes/comments/shares reference an existing post when one exists."""
    event_type = rng.choices([t for t, _ in EVENT_MIX], weights=[w for _, w in EVENT_MIX])[0]
    user_id = str(uuid.UUID(int=rng.getrandbits(128)))

    if event_type == EventType.USER_REGISTRATION:
        data = {"user_id": user_id, "email": f"user{seq}@example.com", "source": "generator"}
    elif event_type == EventType.CONTENT_CREATION or not post_ids:
        event_type = EventType.CONTENT_CREATION
        post_id = str(uuid.UUID(int=rng.getrandbits(128)))
        post_ids.append(post_id)
        data = {"post_id": post_id, "content": f"Generated post {seq}", "source": "generator"}
    elif event_type == EventType.CONTENT_COMMENT:
        data = {"post_id": rng.choice(post_ids), "comment": rng.choice(COMMENTS)}
    else:
        data = {"post_id": rng.choice(post_ids)}

    data["seq"] = seq
    return StreamEvent(
        event_type=event_type,
        event_id=str(uuid.UUID(int=rng.getrandbits(128))),
        timestamp=datetime.now(),
        user_id=user_id,
        session_id=str(uuid.UUID(int=rng.getrandbits(128))),
        data=data,
    )


@dataclass
class SendResult:
    seq: int
    event_id: str
    sent_at: float
    acked_at: Optional[float] = None
    error: Optional[str] = None

    @property
    def acked(self) -> bool:
        return self.acked_at is not None


class EventGenerator:
    """Sends events at a target rate and records the outcome of every send."""

    def __init__(
        self,
        producer,
        rate: float,
        seed: Optional[int] = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        if rate <= 0:
            raise ValueError("rate must be greater than 0")
        self._producer = producer
        self._interval = 1.0 / rate
        self._rng = random.Random(seed)
        self._clock = clock
        self._sleep = sleep
        self._post_ids: List[str] = []
        self.results: List[SendResult] = []

    def run(self, stop: threading.Event, max_events: Optional[int] = None, duration: Optional[float] = None) -> None:
        start = self._clock()
        seq = 0
        while not stop.is_set():
            if max_events is not None and seq >= max_events:
                break
            if duration is not None and self._clock() - start >= duration:
                break
            due = start + seq * self._interval
            if duration is not None and due - start >= duration:
                break  # the next event would be scheduled after the deadline
            delay = due - self._clock()
            if delay > 0:
                self._sleep(delay)
            event = make_event(seq, self._rng, self._post_ids)
            result = SendResult(seq=seq, event_id=event.event_id, sent_at=self._clock())
            try:
                self._producer.produce_event(event)
                result.acked_at = self._clock()
            except ProduceError as exc:
                result.error = str(exc)
            self.results.append(result)
            seq += 1

    @property
    def acked_ids(self) -> List[str]:
        return [r.event_id for r in self.results if r.acked]

    @property
    def failed(self) -> List[SendResult]:
        return [r for r in self.results if not r.acked]


def max_ack_gap(results: List[SendResult]) -> float:
    """Longest time between two consecutive acknowledgements (a proxy for write unavailability)."""
    times = sorted(r.acked_at for r in results if r.acked_at is not None)
    return max((b - a for a, b in zip(times, times[1:])), default=0.0)


def add_cluster_arguments(parser: argparse.ArgumentParser) -> None:
    defaults = Settings()
    parser.add_argument(
        "--bootstrap",
        default=",".join(defaults.bootstrap_servers),
        help="Comma-separated bootstrap servers (list every broker so one dead broker is survivable)",
    )
    parser.add_argument("--topic", default=defaults.topic)
    parser.add_argument("--partitions", type=int, default=defaults.partitions)
    parser.add_argument("--replication-factor", type=int, default=defaults.replication_factor)
    parser.add_argument("--min-isr", type=int, default=defaults.min_insync_replicas)
    parser.add_argument("--ack-timeout", type=float, default=defaults.ack_timeout_seconds)


def settings_from_args(args: argparse.Namespace) -> Settings:
    return Settings(
        bootstrap_servers=tuple(s.strip() for s in args.bootstrap.split(",") if s.strip()),
        topic=args.topic,
        partitions=args.partitions,
        replication_factor=args.replication_factor,
        min_insync_replicas=args.min_isr,
        ack_timeout_seconds=args.ack_timeout,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Generate StreamSocial events into Kafka.")
    add_cluster_arguments(parser)
    parser.add_argument("--rate", type=float, default=20.0, help="Target events per second (default 20)")
    parser.add_argument("--count", type=int, default=None, help="Stop after this many events")
    parser.add_argument("--duration", type=float, default=None, help="Stop after this many seconds")
    parser.add_argument("--seed", type=int, default=None, help="Random seed for reproducible event content")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    if args.count is None and args.duration is None:
        args.duration = 10.0
    settings = settings_from_args(args)
    producer = ClusterEventsProducer(settings)
    generator = EventGenerator(producer, rate=args.rate, seed=args.seed)
    stop = threading.Event()
    try:
        generator.run(stop, max_events=args.count, duration=args.duration)
    except KeyboardInterrupt:
        stop.set()
    finally:
        producer.close()
    total = len(generator.results)
    acked = len(generator.acked_ids)
    print(f"Sent {total} events to {settings.topic}: {acked} acked, {total - acked} failed, "
          f"longest gap between acks {max_ack_gap(generator.results):.2f}s")
    return 0 if acked == total else 1


if __name__ == "__main__":
    sys.exit(main())
