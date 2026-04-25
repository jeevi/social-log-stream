from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

from streamscial_unified.platform.observability import metrics as m


@dataclass
class NotificationRecord:
    id: str
    user_id: str
    type: str
    message: str
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class NotificationService:
    """In-memory store; real deployment reads from day57-style consumer + outbox."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._by_user: dict[str, list[NotificationRecord]] = {}
        self.notifications_by_type: dict[str, int] = {}

    def add(self, user_id: str, n_type: str, message: str) -> NotificationRecord:
        rec = NotificationRecord(id=str(uuid.uuid4()), user_id=user_id, type=n_type, message=message)
        with self._lock:
            self._by_user.setdefault(user_id, []).insert(0, rec)
            self.notifications_by_type[n_type] = self.notifications_by_type.get(n_type, 0) + 1
        m.NOTIFICATIONS_EMITTED.labels(type=n_type).inc()
        return rec

    def list_for_user(self, user_id: str, limit: int) -> list[NotificationRecord]:
        with self._lock:
            return list(self._by_user.get(user_id, [])[:limit])

    def stats(self) -> dict[str, object]:
        with self._lock:
            total_notifications = sum(len(items) for items in self._by_user.values())
            by_type = dict(self.notifications_by_type)
        return {"total_notifications": total_notifications, "by_type": by_type}


NOTIFICATIONS = NotificationService()
