import logging
import random
import subprocess
import threading
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, List, Optional

import uvicorn
from fastapi import FastAPI, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from kafka.admin import KafkaAdminClient
from kafka.errors import KafkaError
from pydantic import BaseModel, Field

from config import Settings, load_settings
from consumers.events_consumer import SocialStreamConsumer
from models.events import INTERACTION_EVENT_TYPES, EventType, StreamEvent
from producers.base import ProduceError
from producers.cluster_events_producer import ClusterEventsProducer

logger = logging.getLogger(__name__)


def run_docker(*args: str) -> str:
    result = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=30)
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip())
    return result.stdout.strip()


@dataclass
class Dependencies:
    """Everything the API needs from the outside world, so tests can swap in fakes."""

    producer: Any
    consumers: List[Any]
    admin_client: Any
    run_docker: Callable[..., str] = run_docker


def build_dependencies(settings: Settings) -> Dependencies:
    return Dependencies(
        producer=ClusterEventsProducer(settings),
        consumers=[SocialStreamConsumer(settings) for _ in range(settings.consumer_count)],
        admin_client=KafkaAdminClient(bootstrap_servers=list(settings.bootstrap_servers)),
    )


class UserRegistrationEvent(BaseModel):
    email: str = Field(pattern=r"^[^@\s]+@[^@\s]+$", max_length=254)
    source: str = Field(default="web", max_length=50)


class PostEvent(BaseModel):
    content: str = Field(min_length=1, max_length=1000)
    source: str = Field(default="web", max_length=50)


def create_app(settings: Optional[Settings] = None, deps: Optional[Dependencies] = None) -> FastAPI:
    settings = settings or load_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        active = app.state.deps or build_dependencies(settings)
        app.state.deps = active
        threads = [
            threading.Thread(target=c.start_consuming, daemon=True, name=f"consumer-{i}")
            for i, c in enumerate(active.consumers)
        ]
        for thread in threads:
            thread.start()
        try:
            yield
        finally:
            for consumer in active.consumers:
                consumer.close()
            for closable in (active.producer, active.admin_client):
                close = getattr(closable, "close", None)
                if close:
                    close()
            for thread in threads:
                thread.join(timeout=5)

    app = FastAPI(
        title="Social Stream API",
        version="0.1.0",
        docs_url="/api/docs",
        redoc_url="/api/redoc",
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.deps = deps

    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(settings.cors_origins),
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.exception_handler(ProduceError)
    async def produce_error_handler(request: Request, exc: ProduceError):
        return JSONResponse(status_code=503, content={"detail": str(exc)})

    @app.exception_handler(KafkaError)
    async def kafka_error_handler(request: Request, exc: KafkaError):
        return JSONResponse(status_code=503, content={"detail": f"Kafka unavailable: {exc}"})

    def get_deps(request: Request) -> Dependencies:
        return request.app.state.deps

    def all_events(d: Dependencies) -> List[dict]:
        events = [e for c in d.consumers for e in c.get_processed_events()]
        events.sort(key=lambda e: e["timestamp"])
        return events

    def find_post(d: Dependencies, post_id: str) -> Optional[dict]:
        return next((e for e in all_events(d) if e["data"].get("post_id") == post_id), None)

    def publish(d: Dependencies, event_type: EventType, data: dict, user_id: Optional[str] = None) -> str:
        return d.producer.produce_event(
            StreamEvent(
                event_type=event_type,
                event_id=str(uuid.uuid4()),
                timestamp=datetime.now(),
                user_id=user_id or str(uuid.uuid4()),
                session_id=str(uuid.uuid4()),
                data=data,
            )
        )

    def post_not_found(post_id: str) -> JSONResponse:
        return JSONResponse(status_code=404, content={"message": "Post not found", "post_id": post_id})

    # ----- events -----------------------------------------------------------

    @app.get("/")
    async def root():
        return {
            "message": "Social Stream API",
            "docs": "/api/docs",
            "endpoints": {
                "register_user": "POST /events/user/register",
                "create_post": "POST /events/post/create",
                "like_post": "POST /events/post/like?post_id=",
                "comment_post": "POST /events/post/comment?post_id=&comment=",
                "share_post": "POST /events/post/share?post_id=",
                "recent_events": "GET /events/recent",
                "event_stats": "GET /events/stats",
                "cluster": "GET /cluster/health, /cluster/metadata, /cluster/brokers",
                "partitions": "GET /partitions/leadership",
                "consumers": "GET /consumers/stats, /consumers/load",
            },
        }

    @app.post("/events/user/register")
    async def register_user(event: UserRegistrationEvent, request: Request):
        d = get_deps(request)
        user_id = str(uuid.uuid4())
        event_id = publish(
            d,
            EventType.USER_REGISTRATION,
            {"user_id": user_id, "email": event.email, "source": event.source},
            user_id=user_id,
        )
        return {"message": "User registered successfully", "user_id": user_id, "event_id": event_id}

    @app.get("/events/recent")
    async def get_recent_events(request: Request, limit: int = Query(10, ge=1, le=500)):
        """The most recent processed events, newest first."""
        events = all_events(get_deps(request))
        return {"success": True, "events": list(reversed(events))[:limit]}

    @app.get("/events/stats")
    async def get_event_stats(request: Request):
        """Cumulative counts since the consumers started (not limited to the retained window)."""
        d = get_deps(request)
        totals = {}
        for consumer in d.consumers:
            for event_type, count in consumer.get_event_counts().items():
                totals[event_type] = totals.get(event_type, 0) + count
        return {
            "success": True,
            "stats": {
                "total_events": sum(totals.values()),
                "user_registrations": totals.get(EventType.USER_REGISTRATION, 0),
                "content_interactions": sum(totals.get(t, 0) for t in INTERACTION_EVENT_TYPES),
            },
        }

    @app.post("/events/post/create")
    async def create_post(post: PostEvent, request: Request):
        d = get_deps(request)
        post_id = str(uuid.uuid4())
        event_id = publish(
            d,
            EventType.CONTENT_CREATION,
            {"post_id": post_id, "content": post.content, "source": post.source},
        )
        return {"message": "Post created successfully", "post_id": post_id, "event_id": event_id}

    @app.post("/events/post/like")
    async def like_post(request: Request, post_id: str = Query(min_length=1)):
        d = get_deps(request)
        if not find_post(d, post_id):
            return post_not_found(post_id)
        publish(d, EventType.CONTENT_LIKE, {"post_id": post_id})
        return {"message": "Post liked successfully", "post_id": post_id}

    @app.post("/events/post/comment")
    async def comment_post(
        request: Request,
        post_id: str = Query(min_length=1),
        comment: str = Query(min_length=1, max_length=500),
    ):
        d = get_deps(request)
        if not find_post(d, post_id):
            return post_not_found(post_id)
        publish(d, EventType.CONTENT_COMMENT, {"post_id": post_id, "comment": comment})
        return {"message": "Post commented successfully", "post_id": post_id}

    @app.post("/events/post/share")
    async def share_post(request: Request, post_id: str = Query(min_length=1)):
        d = get_deps(request)
        if not find_post(d, post_id):
            return post_not_found(post_id)
        publish(d, EventType.CONTENT_SHARE, {"post_id": post_id})
        return {"message": "Post shared successfully", "post_id": post_id}

    # ----- cluster ----------------------------------------------------------

    def live_broker_ids(d: Dependencies) -> set:
        try:
            cluster = d.admin_client.describe_cluster()
            return {b["node_id"] for b in cluster["brokers"]}
        except Exception:
            logger.warning("Could not describe cluster", exc_info=True)
            return set()

    @app.get("/cluster/health")
    async def get_cluster_health(request: Request):
        d = get_deps(request)
        cluster = d.admin_client.describe_cluster()
        live = len(cluster["brokers"])
        expected = len(settings.brokers)
        if live >= expected:
            status = "healthy"
        elif live >= settings.min_insync_replicas:
            status = "degraded"
        else:
            status = "unavailable"
        return {"brokers": live, "expected_brokers": expected, "topics": len(d.admin_client.list_topics()), "status": status}

    @app.get("/cluster/metadata")
    async def get_cluster_metadata(request: Request):
        d = get_deps(request)
        cluster = d.admin_client.describe_cluster()
        return {"brokers": cluster["brokers"], "topics": d.admin_client.list_topics()}

    @app.get("/consumers/stats")
    async def get_consumers_stats(request: Request):
        groups = get_deps(request).admin_client.list_consumer_groups()
        return {"consumer_groups": len(groups), "groups": [group_id for group_id, _protocol in groups]}

    @app.get("/cluster/brokers")
    async def get_cluster_brokers(request: Request):
        live_ids = live_broker_ids(get_deps(request))
        return {
            "brokers": [
                {"id": b.id, "host": b.host, "port": b.port, "status": "up" if b.id in live_ids else "down"}
                for b in settings.brokers
            ]
        }

    @app.get("/partitions/leadership")
    async def get_partitions_leadership(request: Request):
        d = get_deps(request)
        try:
            info = d.admin_client.describe_topics([settings.topic])
        except Exception as exc:
            return {"topic": settings.topic, "partitions": [], "error": str(exc)}
        partitions = [
            {
                "partition": p["partition"],
                "leader": p["leader"],
                "replicas": p["replicas"],
                "in_sync_replicas": p["isr"],
            }
            for topic in info
            for p in topic["partitions"]
        ]
        partitions.sort(key=lambda p: p["partition"])
        return {"topic": settings.topic, "partitions": partitions}

    @app.get("/consumers/load")
    async def get_consumers_load(request: Request):
        d = get_deps(request)
        return {
            "consumers": [
                {"consumer_id": f"consumer-{i}", "events_processed": c.total_processed}
                for i, c in enumerate(d.consumers)
            ]
        }

    # ----- fault injection (shells out to docker; disabled unless enabled) ---

    def fault_injection_disabled() -> Optional[JSONResponse]:
        if settings.enable_fault_injection:
            return None
        return JSONResponse(
            status_code=403,
            content={"success": False, "message": "Fault injection is disabled. Set ENABLE_FAULT_INJECTION=1 to enable it."},
        )

    def broker_by_id(broker_id: int):
        return next((b for b in settings.brokers if b.id == broker_id), None)

    def failure(status: int, message: str) -> JSONResponse:
        return JSONResponse(status_code=status, content={"success": False, "message": message})

    def would_break_min_isr(live_ids: set) -> bool:
        return len(live_ids) <= settings.min_insync_replicas

    @app.post("/cluster/broker/{broker_id}/stop")
    async def stop_broker(broker_id: int, request: Request, force: bool = False):
        blocked = fault_injection_disabled()
        if blocked:
            return blocked
        d = get_deps(request)
        broker = broker_by_id(broker_id)
        if not broker:
            return failure(404, f"Unknown broker id {broker_id}")
        live_ids = live_broker_ids(d)
        if not force and broker_id in live_ids and would_break_min_isr(live_ids):
            return failure(
                409,
                f"Refusing to stop broker {broker_id}: only {len(live_ids)} brokers are up and "
                f"min.insync.replicas is {settings.min_insync_replicas}, so writes would fail. Pass force=true to override.",
            )
        try:
            d.run_docker("stop", broker.container)
        except Exception as exc:
            return failure(502, str(exc))
        return {"success": True, "message": f"Broker {broker_id} stopped", "broker_id": broker_id}

    @app.post("/cluster/broker/{broker_id}/start")
    async def start_broker(broker_id: int, request: Request):
        blocked = fault_injection_disabled()
        if blocked:
            return blocked
        d = get_deps(request)
        broker = broker_by_id(broker_id)
        if not broker:
            return failure(404, f"Unknown broker id {broker_id}")
        try:
            d.run_docker("start", broker.container)
        except Exception as exc:
            return failure(502, str(exc))
        return {"success": True, "message": f"Broker {broker_id} restarted", "broker_id": broker_id}

    @app.post("/cluster/simulate-failure")
    async def simulate_cluster_failure(request: Request):
        blocked = fault_injection_disabled()
        if blocked:
            return blocked
        d = get_deps(request)
        live_ids = live_broker_ids(d)
        if would_break_min_isr(live_ids):
            return failure(
                409,
                f"Refusing to simulate a failure: only {len(live_ids)} brokers are up and "
                f"min.insync.replicas is {settings.min_insync_replicas}.",
            )
        candidates = [b for b in settings.brokers if b.id in live_ids]
        if not candidates:
            return failure(409, "No live brokers to stop")
        broker = random.choice(candidates)
        try:
            d.run_docker("stop", broker.container)
        except Exception as exc:
            return failure(502, str(exc))
        return {"success": True, "message": f"Simulated failure: broker {broker.id} stopped", "broker_id": broker.id}

    return app


# Kafka connections are opened in the app lifespan, so importing this module is side-effect free.
app = create_app()


if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
