from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

from streamscial_unified.platform.observability import metrics as m
from streamscial_unified.services.content.models import PostCreate, PostOut
from streamscial_unified.services.notification.service import NOTIFICATIONS


@dataclass
class _Post:
    id: str
    user_id: str
    content: str
    created_at: datetime
    likers: set[str] = field(default_factory=set)


class ContentService:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._posts: dict[str, _Post] = {}
        self._idempotency: dict[str, str] = {}  # key -> post_id

    def create_post(
        self,
        body: PostCreate,
        *,
        idempotency_key: str | None,
    ) -> PostOut:
        if idempotency_key:
            with self._lock:
                if idempotency_key in self._idempotency:
                    pid = self._idempotency[idempotency_key]
                    p = self._posts[pid]
                    return self._to_out(p)
        post_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc)
        p = _Post(id=post_id, user_id=body.user_id, content=body.content, created_at=now)
        with self._lock:
            if idempotency_key:
                if idempotency_key in self._idempotency:
                    return self._to_out(self._posts[self._idempotency[idempotency_key]])
                self._idempotency[idempotency_key] = post_id
            self._posts[post_id] = p
        m.CONTENT_POSTS.labels(state="created").inc()
        m.BROKER_MESSAGES_IN.labels("local", "posts").inc()
        NOTIFICATIONS.add(body.user_id, "post_created", f"Your post {post_id} was created")
        return self._to_out(p)

    def like_post(self, post_id: str, user_id: str) -> dict[str, str | int]:
        with self._lock:
            p = self._posts.get(post_id)
            if p is None:
                m.CONTENT_LIKES.labels(state="not_found").inc()
                raise KeyError("post not found")
            p.likers.add(user_id)
        m.CONTENT_LIKES.labels(state="ok").inc()
        m.BROKER_MESSAGES_IN.labels("local", "likes").inc()
        NOTIFICATIONS.add(
            p.user_id,
            "post_liked",
            f"User {user_id} liked your post {post_id}",
        )
        return {"post_id": post_id, "user_id": user_id, "like_count": len(p.likers)}

    def list_posts(self, limit: int) -> list[PostOut]:
        with self._lock:
            ordered = sorted(self._posts.values(), key=lambda x: x.created_at, reverse=True)
        return [self._to_out(p) for p in ordered[:limit]]

    def stats(self) -> dict[str, int]:
        with self._lock:
            total_posts = len(self._posts)
            total_likes = sum(len(post.likers) for post in self._posts.values())
        return {"total_posts": total_posts, "total_likes": total_likes}

    @staticmethod
    def _to_out(p: _Post) -> PostOut:
        return PostOut(
            id=p.id,
            user_id=p.user_id,
            content=p.content,
            created_at=p.created_at,
            like_count=len(p.likers),
        )


CONTENT = ContentService()
