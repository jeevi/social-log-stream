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

KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092", "localhost:9093", "localhost:9094"]

app = FastAPI(
    title="Social Stream API",
    version="0.1.0",
    docs_url="/api/docs",
    redoc_url="/api/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

producer = SocialStreamProducer()
consumer = SocialStreamConsumer()
admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)


@app.on_event("startup")
async def startup_event():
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
    return {"success": True, "events": consumer.get_processed_events()[:limit]}


def _find_post(post_id: str):
    return next(
        (e for e in consumer.get_processed_events() if e["data"].get("post_id") == post_id),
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

if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
