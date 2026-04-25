from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True)
class LegacyDashboardRoute:
    name: str
    target_url: str
    source_day: str


LEGACY_DASHBOARD_REGISTRY: dict[str, LegacyDashboardRoute] = {
    "connect-monitoring": LegacyDashboardRoute(
        name="connect-monitoring",
        target_url="http://localhost:9036",
        source_day="day36/day36-connect-monitoring",
    ),
    "error-handling": LegacyDashboardRoute(
        name="error-handling",
        target_url="http://localhost:9040",
        source_day="day40/streamsocial-day40-error-handling",
    ),
    "security-dashboard": LegacyDashboardRoute(
        name="security-dashboard",
        target_url="http://localhost:9056",
        source_day="day56/day56_kafka_tls",
    ),
}
