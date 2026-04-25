"""Prometheus metrics registry (connect/broker-style names aligned with day36/51/52 course modules).

Uses prometheus_client, the standard way to expose ``/metrics`` from Python process workers.
For multi-worker / multiprocess, set ``PROMETHEUS_MULTIPROC_DIR`` and use a multiprocess registry
(see prometheus_client documentation).
"""
from __future__ import annotations

from prometheus_client import (
    Counter,
    Gauge,
    Histogram,
    Info,
)

INFO = Info("streamscial_gateway", "Build and gateway identity")

HTTP_REQUESTS = Counter(
    "streamscial_http_requests_total",
    "HTTP requests with normalized path label",
    ("method", "path"),
)
HTTP_REQUEST_DURATION = Histogram(
    "streamscial_http_request_duration_seconds",
    "HTTP request latency in seconds",
    ("method", "path"),
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)

# Course-aligned aggregate placeholders; updated as subsystems do work (in-memory in unified stack).
BROKER_MESSAGES_IN = Counter(
    "streamscial_broker_messages_in_total",
    "Broker-style message ingress counter (aggregated; mirrors day51 JMX view)",
    ("cluster", "topic"),
)
CONSUMER_LAG = Gauge(
    "streamscial_consumer_lag_total",
    "Proxy consumer lag (aggregated; mirrors day52 client lag view)",
    ("group", "topic"),
)
CONNECT_HEALTH_SCORE = Gauge(
    "streamscial_connect_health_score",
    "Connect-style health 0-1 (mirrors day36 connector view)",
    ("cluster", "connector_name"),
)

CONTENT_POSTS = Counter("streamscial_content_posts_total", "Posts created", ("state",))
CONTENT_LIKES = Counter("streamscial_content_likes_total", "Post likes", ("state",))
NOTIFICATIONS_EMITTED = Counter(
    "streamscial_notifications_events_total", "Notification events", ("type",)
)
MODERATION_SUBMITTED = Counter("streamscial_moderation_submitted_total", "Moderation jobs", ("state",))
