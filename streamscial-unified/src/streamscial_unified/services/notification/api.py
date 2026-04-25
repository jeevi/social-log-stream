from __future__ import annotations

from fastapi import APIRouter, Query

from streamscial_unified.services.notification.service import NOTIFICATIONS

router = APIRouter(prefix="/api/v1/notifications", tags=["notifications"])


@router.get("/health")
def notification_health() -> dict[str, str]:
    return {"status": "ok", "service": "notifications"}


@router.get("/{user_id}")
def get_notifications(
    user_id: str,
    limit: int = Query(default=10, ge=1, le=500),
) -> dict:
    items = NOTIFICATIONS.list_for_user(user_id, limit)
    return {
        "user_id": user_id,
        "notifications": [
            {
                "id": n.id,
                "user_id": n.user_id,
                "type": n.type,
                "message": n.message,
                "created_at": n.created_at.isoformat(),
            }
            for n in items
        ],
    }
