"""Runtime configuration, read from environment variables with safe defaults."""
import os
from dataclasses import dataclass
from typing import Mapping, Tuple


@dataclass(frozen=True)
class BrokerInfo:
    id: int
    host: str
    port: int
    container: str


DEFAULT_BROKERS: Tuple[BrokerInfo, ...] = (
    BrokerInfo(1, "localhost", 9092, "kafka-broker-1"),
    BrokerInfo(2, "localhost", 9093, "kafka-broker-2"),
    BrokerInfo(3, "localhost", 9094, "kafka-broker-3"),
)


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: Tuple[str, ...] = tuple(f"{b.host}:{b.port}" for b in DEFAULT_BROKERS)
    topic: str = "streamsocial-events-clustered"
    consumer_group: str = "streamsocial-cluster-consumers"
    partitions: int = 9
    replication_factor: int = 3
    min_insync_replicas: int = 2
    consumer_count: int = 3
    max_retained_events: int = 1000
    ack_timeout_seconds: float = 10.0
    auto_offset_reset: str = "latest"
    cors_origins: Tuple[str, ...] = ("http://localhost:3000",)
    # The stop/start/simulate-failure endpoints shell out to `docker`, so they
    # are off unless explicitly enabled.
    enable_fault_injection: bool = False
    brokers: Tuple[BrokerInfo, ...] = DEFAULT_BROKERS


def _split(value: str) -> Tuple[str, ...]:
    return tuple(part.strip() for part in value.split(",") if part.strip())


def _int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc


def _float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name)
    if raw is None or raw == "":
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc


def _bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    raw = env.get(name)
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def parse_brokers(raw: str) -> Tuple[BrokerInfo, ...]:
    """Parse ``KAFKA_BROKERS``: comma-separated ``id=host:port=container`` entries.

    Example: ``1=localhost:9092=kafka-1,2=localhost:9093=kafka-2``
    """
    brokers = []
    for entry in _split(raw):
        try:
            broker_id, address, container = entry.split("=")
            host, port = address.rsplit(":", 1)
            brokers.append(BrokerInfo(int(broker_id), host, int(port), container))
        except ValueError as exc:
            raise ValueError(
                f"Invalid KAFKA_BROKERS entry {entry!r}; expected id=host:port=container"
            ) from exc
    return tuple(brokers)


def load_settings(env: Mapping[str, str] = os.environ) -> Settings:
    defaults = Settings()
    brokers = parse_brokers(env.get("KAFKA_BROKERS", "")) or defaults.brokers
    bootstrap = _split(env.get("KAFKA_BOOTSTRAP_SERVERS", "")) or tuple(f"{b.host}:{b.port}" for b in brokers)
    cors = _split(env.get("CORS_ORIGINS", ""))
    return Settings(
        brokers=brokers,
        bootstrap_servers=bootstrap,
        topic=env.get("KAFKA_TOPIC", defaults.topic),
        consumer_group=env.get("KAFKA_CONSUMER_GROUP", defaults.consumer_group),
        partitions=_int(env, "KAFKA_PARTITIONS", defaults.partitions),
        replication_factor=_int(env, "KAFKA_REPLICATION_FACTOR", defaults.replication_factor),
        min_insync_replicas=_int(env, "KAFKA_MIN_ISR", defaults.min_insync_replicas),
        consumer_count=_int(env, "CONSUMER_COUNT", defaults.consumer_count),
        max_retained_events=_int(env, "MAX_RETAINED_EVENTS", defaults.max_retained_events),
        ack_timeout_seconds=_float(env, "ACK_TIMEOUT_SECONDS", defaults.ack_timeout_seconds),
        auto_offset_reset=env.get("KAFKA_AUTO_OFFSET_RESET", defaults.auto_offset_reset),
        cors_origins=cors or defaults.cors_origins,
        enable_fault_injection=_bool(env, "ENABLE_FAULT_INJECTION", defaults.enable_fault_injection),
    )
