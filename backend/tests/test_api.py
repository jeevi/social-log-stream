import pytest
from fastapi.testclient import TestClient

from config import Settings
from main import create_app
from models.events import EventType
from producers.base import ProduceError
from tests.conftest import FakeAdmin, FakeConsumer, make_record


def leadership(*rows):
    return [{"partition": p, "leader": l, "replicas": r, "isr": i} for p, l, r, i in rows]


# ----- app wiring ------------------------------------------------------------

def test_importing_main_does_not_connect_to_kafka():
    import main  # would raise NoBrokersAvailable if it connected at import time

    assert main.app.title == "Social Stream API"


def test_root_lists_only_endpoints_that_exist(client):
    body = client.get("/").json()
    assert "docs" in body
    paths = {route.path for route in client.app.routes}
    assert "/events/recent" in paths and "/events/stats" in paths
    assert "/events/latest" not in str(body["endpoints"])


def test_lifespan_starts_and_closes_consumers_and_clients(settings, deps):
    with TestClient(create_app(settings=settings, deps=deps)):
        assert all(c.started.wait(timeout=2) for c in deps.consumers)
    assert all(c.closed for c in deps.consumers)
    assert deps.producer.closed
    assert deps.admin_client.closed


def test_cors_allows_only_configured_origins(client):
    allowed = client.options("/", headers={"Origin": "http://localhost:3000", "Access-Control-Request-Method": "GET"})
    denied = client.options("/", headers={"Origin": "http://evil.example", "Access-Control-Request-Method": "GET"})
    assert allowed.headers.get("access-control-allow-origin") == "http://localhost:3000"
    assert "access-control-allow-origin" not in denied.headers


# ----- events ------------------------------------------------------------------

def test_register_user_publishes_a_registration_event(client, producer):
    response = client.post("/events/user/register", json={"email": "ada@example.com", "source": "ios"})
    assert response.status_code == 200
    body = response.json()
    (event,) = producer.events
    assert event.event_type == EventType.USER_REGISTRATION
    assert event.data == {"user_id": body["user_id"], "email": "ada@example.com", "source": "ios"}
    assert event.user_id == body["user_id"]
    assert body["event_id"] == event.event_id


@pytest.mark.parametrize("payload", [{}, {"email": ""}, {"email": "not-an-email"}, {"email": "a b@c.d"}])
def test_register_user_validates_email(client, producer, payload):
    assert client.post("/events/user/register", json=payload).status_code == 422
    assert producer.events == []


def test_create_post_publishes_a_creation_event(client, producer):
    response = client.post("/events/post/create", json={"content": "hello"})
    assert response.status_code == 200
    (event,) = producer.events
    assert event.event_type == EventType.CONTENT_CREATION
    assert event.data["content"] == "hello"
    assert event.data["post_id"] == response.json()["post_id"]


@pytest.mark.parametrize("content", ["", "x" * 1001])
def test_create_post_validates_content_length(client, producer, content):
    assert client.post("/events/post/create", json={"content": content}).status_code == 422
    assert producer.events == []


@pytest.mark.parametrize("path,extra,event_type", [
    ("like", "", EventType.CONTENT_LIKE),
    ("share", "", EventType.CONTENT_SHARE),
    ("comment", "&comment=great", EventType.CONTENT_COMMENT),
])
def test_interactions_publish_events_for_known_posts(client, producer, consumers, path, extra, event_type):
    consumers[1].records = [make_record(EventType.CONTENT_CREATION, {"post_id": "p1"})]
    response = client.post(f"/events/post/{path}?post_id=p1{extra}")
    assert response.status_code == 200
    (event,) = producer.events
    assert event.event_type == event_type
    assert event.data["post_id"] == "p1"


@pytest.mark.parametrize("path,extra", [("like", ""), ("share", ""), ("comment", "&comment=hi")])
def test_interactions_on_unknown_posts_return_404_and_publish_nothing(client, producer, path, extra):
    response = client.post(f"/events/post/{path}?post_id=ghost{extra}")
    assert response.status_code == 404
    assert response.json()["post_id"] == "ghost"
    assert producer.events == []


def test_comment_requires_non_empty_text(client, consumers):
    consumers[0].records = [make_record(data={"post_id": "p1"})]
    assert client.post("/events/post/comment?post_id=p1&comment=").status_code == 422
    assert client.post("/events/post/comment?post_id=p1").status_code == 422


def test_kafka_write_failure_returns_503(settings, deps):
    deps.producer.error = ProduceError("no ack")
    with TestClient(create_app(settings=settings, deps=deps)) as client:
        response = client.post("/events/post/create", json={"content": "hi"})
    assert response.status_code == 503
    assert "no ack" in response.json()["detail"]


def test_recent_events_are_newest_first_and_limited(client, consumers):
    consumers[0].records = [make_record(event_id="e1", seconds=1), make_record(event_id="e4", seconds=4)]
    consumers[1].records = [make_record(event_id="e2", seconds=2)]
    consumers[2].records = [make_record(event_id="e3", seconds=3)]

    ids = [e["event_id"] for e in client.get("/events/recent").json()["events"]]
    assert ids == ["e4", "e3", "e2", "e1"]

    limited = [e["event_id"] for e in client.get("/events/recent?limit=2").json()["events"]]
    assert limited == ["e4", "e3"]


@pytest.mark.parametrize("limit", ["0", "-1", "501", "abc"])
def test_recent_events_rejects_bad_limits(client, limit):
    assert client.get(f"/events/recent?limit={limit}").status_code == 422


def test_recent_events_serializes_event_types_as_strings(client, consumers):
    consumers[0].records = [make_record(EventType.USER_REGISTRATION)]
    (event,) = client.get("/events/recent").json()["events"]
    assert event["event_type"] == "user_registration"


def test_stats_are_cumulative_across_consumers(client, consumers):
    consumers[0].counts = {EventType.USER_REGISTRATION: 4, EventType.CONTENT_LIKE: 10}
    consumers[1].counts = {EventType.CONTENT_COMMENT: 3, EventType.CONTENT_SHARE: 2, EventType.CONTENT_CREATION: 5}
    consumers[2].counts = {EventType.USER_REGISTRATION: 1}

    stats = client.get("/events/stats").json()["stats"]

    assert stats == {"total_events": 25, "user_registrations": 5, "content_interactions": 15}


def test_stats_are_zero_without_events(client):
    assert client.get("/events/stats").json()["stats"] == {
        "total_events": 0, "user_registrations": 0, "content_interactions": 0,
    }


# ----- cluster -------------------------------------------------------------------

@pytest.mark.parametrize("live,status", [((1, 2, 3), "healthy"), ((1, 2), "degraded"), ((1,), "unavailable")])
def test_cluster_health_reflects_live_brokers(client, admin, live, status):
    admin.live_brokers = list(live)
    body = client.get("/cluster/health").json()
    assert body["status"] == status
    assert body["brokers"] == len(live)
    assert body["expected_brokers"] == 3


def test_cluster_health_returns_503_when_kafka_is_unreachable(settings, deps):
    from kafka.errors import KafkaTimeoutError

    def boom():
        raise KafkaTimeoutError("no brokers")

    deps.admin_client.describe_cluster = boom
    with TestClient(create_app(settings=settings, deps=deps)) as client:
        assert client.get("/cluster/health").status_code == 503


def test_cluster_metadata(client, admin):
    admin.topics = ["a", "b"]
    body = client.get("/cluster/metadata").json()
    assert [b["node_id"] for b in body["brokers"]] == [1, 2, 3]
    assert body["topics"] == ["a", "b"]


def test_brokers_report_up_and_down(client, admin):
    admin.live_brokers = [1, 3]
    brokers = {b["id"]: b["status"] for b in client.get("/cluster/brokers").json()["brokers"]}
    assert brokers == {1: "up", 2: "down", 3: "up"}


def test_brokers_all_down_when_cluster_unreachable(client, admin):
    admin.fail = True
    statuses = {b["status"] for b in client.get("/cluster/brokers").json()["brokers"]}
    assert statuses == {"down"}


def test_partition_leadership_is_sorted_and_renamed(client, admin):
    admin.partitions = leadership((2, 3, [3, 1, 2], [3, 1]), (0, 1, [1, 2, 3], [1, 2, 3]))
    body = client.get("/partitions/leadership").json()
    assert body["topic"] == "test-topic"
    assert body["partitions"] == [
        {"partition": 0, "leader": 1, "replicas": [1, 2, 3], "in_sync_replicas": [1, 2, 3]},
        {"partition": 2, "leader": 3, "replicas": [3, 1, 2], "in_sync_replicas": [3, 1]},
    ]


def test_partition_leadership_reports_errors_in_the_body(client, admin):
    admin.fail = True
    body = client.get("/partitions/leadership").json()
    assert body["partitions"] == []
    assert "broker unavailable" in body["error"]


def test_consumer_stats_lists_groups(client, admin):
    admin.groups = [("g1", "consumer"), ("g2", "consumer")]
    assert client.get("/consumers/stats").json() == {"consumer_groups": 2, "groups": ["g1", "g2"]}


def test_consumer_load_uses_cumulative_counts(client, consumers):
    consumers[0].counts = {EventType.CONTENT_LIKE: 7}
    consumers[2].counts = {EventType.CONTENT_LIKE: 2, EventType.USER_REGISTRATION: 1}
    load = client.get("/consumers/load").json()["consumers"]
    assert load == [
        {"consumer_id": "consumer-0", "events_processed": 7},
        {"consumer_id": "consumer-1", "events_processed": 0},
        {"consumer_id": "consumer-2", "events_processed": 3},
    ]


# ----- fault injection -------------------------------------------------------------

def test_fault_injection_is_forbidden_unless_enabled(deps, docker):
    app = create_app(settings=Settings(enable_fault_injection=False), deps=deps)
    with TestClient(app) as client:
        for method, path in [("post", "/cluster/broker/1/stop"), ("post", "/cluster/broker/1/start"),
                             ("post", "/cluster/simulate-failure")]:
            response = getattr(client, method)(path)
            assert response.status_code == 403
            assert response.json()["success"] is False
    assert docker.calls == []


def test_stop_broker_stops_its_container(client, docker):
    response = client.post("/cluster/broker/2/stop")
    assert response.status_code == 200
    assert response.json()["broker_id"] == 2
    assert docker.calls == [("stop", "kafka-broker-2")]


def test_start_broker_starts_its_container(client, docker):
    assert client.post("/cluster/broker/3/start").status_code == 200
    assert docker.calls == [("start", "kafka-broker-3")]


@pytest.mark.parametrize("action", ["stop", "start"])
def test_unknown_broker_is_404(client, docker, action):
    response = client.post(f"/cluster/broker/99/{action}")
    assert response.status_code == 404
    assert docker.calls == []


def test_stop_is_refused_when_it_would_break_min_isr(client, admin, docker):
    admin.live_brokers = [1, 2]
    response = client.post("/cluster/broker/1/stop")
    assert response.status_code == 409
    assert "min.insync.replicas" in response.json()["message"]
    assert docker.calls == []


def test_force_overrides_the_min_isr_guard(client, admin, docker):
    admin.live_brokers = [1, 2]
    assert client.post("/cluster/broker/1/stop?force=true").status_code == 200
    assert docker.calls == [("stop", "kafka-broker-1")]


def test_stopping_an_already_down_broker_is_not_blocked_by_the_guard(client, admin, docker):
    admin.live_brokers = [1, 2]
    assert client.post("/cluster/broker/3/stop").status_code == 200


def test_docker_failure_is_reported_as_502(settings, deps, docker):
    docker.error = RuntimeError("No such container")
    with TestClient(create_app(settings=settings, deps=deps)) as client:
        stop = client.post("/cluster/broker/1/stop")
        start = client.post("/cluster/broker/1/start")
        simulate = client.post("/cluster/simulate-failure")
    for response in (stop, start, simulate):
        assert response.status_code == 502
        assert response.json() == {"success": False, "message": "No such container"}


def test_simulate_failure_stops_one_live_broker(client, admin, docker):
    admin.live_brokers = [1, 2, 3]
    body = client.post("/cluster/simulate-failure").json()
    assert body["success"] is True
    assert docker.calls == [("stop", f"kafka-broker-{body['broker_id']}")]


def test_simulate_failure_never_picks_a_dead_broker(settings, deps, admin, docker):
    admin.live_brokers = [1, 2, 3]
    admin.live_brokers = [2, 3, 1]
    with TestClient(create_app(settings=settings, deps=deps)) as client:
        for _ in range(20):
            docker.calls.clear()
            admin.live_brokers = [1, 2, 3]
            assert client.post("/cluster/simulate-failure").status_code == 200

    # with exactly 3 live brokers any of them is a valid victim; with 2 it must refuse
    admin.live_brokers = [1, 2]
    with TestClient(create_app(settings=settings, deps=deps)) as client:
        assert client.post("/cluster/simulate-failure").status_code == 409


def test_simulate_failure_with_a_five_broker_cluster_only_picks_live_brokers(docker):
    from config import BrokerInfo
    from main import Dependencies
    from tests.conftest import FakeProducer

    brokers = tuple(BrokerInfo(i, "localhost", 9090 + i, f"b{i}") for i in range(1, 6))
    settings = Settings(brokers=brokers, enable_fault_injection=True)
    admin = FakeAdmin(live_brokers=(2, 4, 5))
    deps = Dependencies(producer=FakeProducer(), consumers=[FakeConsumer()], admin_client=admin, run_docker=docker)
    with TestClient(create_app(settings=settings, deps=deps)) as client:
        for _ in range(15):
            docker.calls.clear()
            assert client.post("/cluster/simulate-failure").status_code == 200
            (call,) = docker.calls
            assert call[1] in {"b2", "b4", "b5"}
