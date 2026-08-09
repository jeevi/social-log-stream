import random
import subprocess
import threading
import uuid
from datetime import datetime

import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from kafka.admin import KafkaAdminClient
from pydantic import BaseModel

from consumers.events_consumer import SocialStreamConsumer
from models.events import EventType, StreamEvent
from producers.events_producer import SocialStreamProducer
from producers.cluster_events_producer import ClusterEventsProducer

KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092", "localhost:9093", "localhost:9094"]
CLUSTERED_TOPIC = "streamsocial-events-clustered"

# Registry of the known brokers for this local dev cluster (see docker-compose-cluster.yml).
# Used to report brokers as "down" when they drop out of describe_cluster(), and to
# scope which containers the fault-tolerance controls are allowed to touch.
BROKER_REGISTRY = [
    {"id": 1, "host": "localhost", "port": 9092, "container": "streamscial-kafka-broker-1-1"},
    {"id": 2, "host": "localhost", "port": 9093, "container": "streamscial-kafka-broker-2-1"},
    {"id": 3, "host": "localhost", "port": 9094, "container": "streamscial-kafka-broker-3-1"},
]

app = FastAPI(
    title="Social Stream API",
    version="0.1.0",
    docs_url="/api/docs",
    redoc_url="/api/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# producer = SocialStreamProducer()
producer = ClusterEventsProducer()
consumers = [SocialStreamConsumer() for _ in range(3)]
admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)


def get_all_processed_events():
    events = [e for c in consumers for e in c.get_processed_events()]
    events.sort(key=lambda e: e["timestamp"])
    return events


@app.on_event("startup")
async def startup_event():
    for consumer in consumers:
        threading.Thread(target=consumer.start_consuming, daemon=True).start()

class UserRegistrationEvent(BaseModel):
    email: str
    source: str = "web"


class PostEvent(BaseModel):
    content: str
    source: str = "web"

@app.post("/events/user/register")
async def register_user(event: UserRegistrationEvent):
    user_id = str(uuid.uuid4())
    session_id = str(uuid.uuid4())
    event_id = producer.produce_event(StreamEvent(
        event_type=EventType.USER_REGISTRATION,
        event_id=str(uuid.uuid4()),
        timestamp=datetime.now(),
        user_id=user_id,
        session_id=session_id,
        data={
            "user_id": user_id,
            "email": event.email,
            "source": event.source,
        },
    ))
    return {
        "message": "User registered successfully",
        "user_id": user_id,
        "event_id": event_id,
    }


@app.get("/")
async def root():
    return {
        "message": "Social Stream API",
        "docs": "/api/docs",
        "endpoints": {
            "register_user": "POST /events/user/register",
            "latest_events": "GET /events/latest",
            "recent_events": "GET /events/recent",
        },
    }


@app.get("/events/recent")
async def get_recent_events(limit: int = 10):
    return {"success": True, "events": get_all_processed_events()[:limit]}


def _find_post(post_id: str):
    return next(
        (e for e in get_all_processed_events() if e["data"].get("post_id") == post_id),
        None,
    )


@app.post("/events/post/create")
async def create_post(post: PostEvent):
    user_id = str(uuid.uuid4())
    session_id = str(uuid.uuid4())
    post_id = str(uuid.uuid4())
    event_id = producer.produce_event(StreamEvent(
        event_type=EventType.CONTENT_CREATION,
        event_id=str(uuid.uuid4()),
        timestamp=datetime.now(),
        user_id=user_id,
        session_id=session_id,
        data={
            "post_id": post_id,
            "content": post.content,
            "source": post.source,
        },
    ))

    return {
        "message": "Post created successfully",
        "post_id": post_id,
        "event_id": event_id,
    }

@app.post("/events/post/like")
async def like_post(post_id: str):
    if not post_id or not _find_post(post_id):
        return {
            "message": "Post not found",
            "post_id": post_id,
        }
    event_id = producer.produce_event(StreamEvent(
        event_type=EventType.CONTENT_LIKE,
        event_id=str(uuid.uuid4()),
        timestamp=datetime.now(),
        user_id=str(uuid.uuid4()),
        session_id=str(uuid.uuid4()),
        data={"post_id": post_id},
    ))
    return {
        "message": "Post liked successfully",
        "post_id": post_id,
    }

@app.post("/events/post/comment")
async def comment_post(post_id: str, comment: str):
    if not post_id or not _find_post(post_id):
        return {
            "message": "Post not found",
            "post_id": post_id
        }

    event_id = producer.produce_event(StreamEvent(
        event_type=EventType.CONTENT_COMMENT,
        event_id=str(uuid.uuid4()),
        timestamp=datetime.now(),
        user_id=str(uuid.uuid4()),
        session_id=str(uuid.uuid4()),
        data={"post_id": post_id, "comment": comment},
    ))
    return {
        "message": "Post commented successfully",
        "post_id": post_id,
    }

@app.post("/events/post/share")
async def share_post(post_id: str):
    if not post_id or not _find_post(post_id):
        return {
            "message": "Post not found",
            "post_id": post_id
        }
    event_id = producer.produce_event(StreamEvent(
        event_type=EventType.CONTENT_SHARE,
        event_id=str(uuid.uuid4()),
        timestamp=datetime.now(),
        user_id=str(uuid.uuid4()),
        session_id=str(uuid.uuid4()),
        data={"post_id": post_id},
    ))
    return {
        "message": "Post shared successfully",
        "post_id": post_id,
    }

@app.get("/cluster/health")
async def get_cluster_health():
    cluster = admin_client.describe_cluster()
    topics = admin_client.list_topics()
    brokers = cluster["brokers"]
    return {
        'brokers': len(brokers),
        'topics': len(topics),
        'status': 'healthy' if len(brokers) >= 2 else 'degraded'
    }

# /cluster/metadata → Broker topology
@app.get("/cluster/metadata")
async def get_cluster_metadata():
    cluster = admin_client.describe_cluster()
    topics = admin_client.list_topics()
    return {
        'brokers': cluster["brokers"],
        'topics': topics,
    }

# /consumers/stats → Consumer group metrics
@app.get("/consumers/stats")
async def get_consumers_stats():
    groups = admin_client.list_consumer_groups()
    return {
        'consumer_groups': len(groups),
        'groups': [group_id for group_id, _protocol in groups],
    }

def _live_broker_ids():
    try:
        cluster = admin_client.describe_cluster()
        return {b["node_id"] for b in cluster["brokers"]}
    except Exception:
        return set()


def _run_docker(*args):
    result = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=30)
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip())
    return result.stdout.strip()


def _broker_by_id(broker_id: int):
    return next((b for b in BROKER_REGISTRY if b["id"] == broker_id), None)


# /cluster/brokers → per-broker status for the Broker Status Grid
@app.get("/cluster/brokers")
async def get_cluster_brokers():
    live_ids = _live_broker_ids()
    return {
        "brokers": [
            {
                "id": b["id"],
                "host": b["host"],
                "port": b["port"],
                "status": "up" if b["id"] in live_ids else "down",
            }
            for b in BROKER_REGISTRY
        ]
    }


# /partitions/leadership → leader + replica assignment per partition
@app.get("/partitions/leadership")
async def get_partitions_leadership():
    try:
        info = admin_client.describe_topics([CLUSTERED_TOPIC])
    except Exception as exc:
        return {"topic": CLUSTERED_TOPIC, "partitions": [], "error": str(exc)}
    partitions = []
    for topic in info:
        for p in topic["partitions"]:
            partitions.append({
                "partition": p["partition"],
                "leader": p["leader"],
                "replicas": p["replicas"],
                "in_sync_replicas": p["isr"],
            })
    partitions.sort(key=lambda p: p["partition"])
    return {"topic": CLUSTERED_TOPIC, "partitions": partitions}


# /consumers/load → events processed per consumer instance, for the Consumer Load Chart
@app.get("/consumers/load")
async def get_consumers_load():
    return {
        "consumers": [
            {"consumer_id": f"consumer-{i}", "events_processed": len(c.get_processed_events())}
            for i, c in enumerate(consumers)
        ]
    }


# /cluster/broker/{broker_id}/stop → fault-tolerance control: take a specific broker down
@app.post("/cluster/broker/{broker_id}/stop")
async def stop_broker(broker_id: int):
    broker = _broker_by_id(broker_id)
    if not broker:
        return {"success": False, "message": f"Unknown broker id {broker_id}"}
    try:
        _run_docker("stop", broker["container"])
    except Exception as exc:
        return {"success": False, "message": str(exc)}
    return {"success": True, "message": f"Broker {broker_id} stopped", "broker_id": broker_id}


# /cluster/broker/{broker_id}/start → fault-tolerance control: restart a stopped broker
@app.post("/cluster/broker/{broker_id}/start")
async def start_broker(broker_id: int):
    broker = _broker_by_id(broker_id)
    if not broker:
        return {"success": False, "message": f"Unknown broker id {broker_id}"}
    try:
        _run_docker("start", broker["container"])
    except Exception as exc:
        return {"success": False, "message": str(exc)}
    return {"success": True, "message": f"Broker {broker_id} restarted", "broker_id": broker_id}


# /cluster/simulate-failure → randomly stop one currently-up broker
@app.post("/cluster/simulate-failure")
async def simulate_cluster_failure():
    live_ids = _live_broker_ids()
    candidates = [b for b in BROKER_REGISTRY if b["id"] in live_ids] or BROKER_REGISTRY
    broker = random.choice(candidates)
    try:
        _run_docker("stop", broker["container"])
    except Exception as exc:
        return {"success": False, "message": str(exc)}
    return {"success": True, "message": f"Simulated failure: broker {broker['id']} stopped", "broker_id": broker["id"]}


if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
