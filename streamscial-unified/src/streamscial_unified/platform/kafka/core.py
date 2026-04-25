from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping


@dataclass(slots=True)
class KafkaBootstrapConfig:
    bootstrap_servers: list[str]
    client_id: str = "streamscial-unified"
    security_protocol: str = "PLAINTEXT"
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class TopicPolicy:
    name: str
    partitions: int
    replication_factor: int
    config: dict[str, str] = field(default_factory=dict)


class KafkaCore:
    """
    Shared Kafka core abstraction used by all services.
    Implementation will be populated by extracted logic from day2/day10/day39.
    """

    def __init__(self, config: KafkaBootstrapConfig) -> None:
        self.config = config

    def producer_config(self) -> dict[str, Any]:
        cfg: dict[str, Any] = {
            "bootstrap.servers": ",".join(self.config.bootstrap_servers),
            "client.id": self.config.client_id,
        }
        cfg.update(self.config.extra)
        return cfg

    def consumer_config(self, group_id: str) -> dict[str, Any]:
        cfg = self.producer_config()
        cfg["group.id"] = group_id
        return cfg

    def topic_admin_plan(self, policies: list[TopicPolicy]) -> list[Mapping[str, Any]]:
        return [
            {
                "name": policy.name,
                "partitions": policy.partitions,
                "replication_factor": policy.replication_factor,
                "config": policy.config,
            }
            for policy in policies
        ]
