from datetime import datetime
from enum import Enum

from pydantic import BaseModel, Field


class EventType(Enum):
    USER_REGISTRATION = "user_registration"
    USER_LOGIN = "user_login"
    USER_LOGOUT = "user_logout"
    USER_UPDATE = "user_update"
    USER_DELETE = "user_delete"
    USER_FOLLOW = "user_follow"
    USER_UNFOLLOW = "user_unfollow"
    USER_BLOCK = "user_block"
    USER_UNBLOCK = "user_unblock"

    CONTENT_CREATION = "content_creation"
    CONTENT_LIKE = "content_like"
    CONTENT_COMMENT = "content_comment"
    CONTENT_SHARE = "content_share"
    CONTENT_REPOST = "content_repost"
    CONTENT_DELETE = "content_delete"
    CONTENT_UPDATE = "content_update"
    CONTENT_VIEW = "content_view"
    CONTENT_DOWNLOAD = "content_download"

    SYSTEM_NOTIFICATION = "system_notification"


# Event types the dashboard counts as "content interactions".
INTERACTION_EVENT_TYPES = (
    EventType.CONTENT_LIKE,
    EventType.CONTENT_COMMENT,
    EventType.CONTENT_SHARE,
)


class StreamEvent(BaseModel):
    event_type: EventType
    event_id: str = Field(description="The unique identifier for the event")
    timestamp: datetime = Field(default_factory=datetime.now, description="The timestamp of the event")
    user_id: str = Field(description="The unique identifier for the user")
    session_id: str = Field(description="The unique identifier for the session")
    data: dict = Field(description="The data of the event")
