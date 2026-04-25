from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

from pydantic import BaseModel, Field

from streamscial_unified.platform.observability import metrics as m
from streamscial_unified.platform.reliability.policies import RetryPolicy, should_route_to_dlq


class ModerationSubmit(BaseModel):
    user_id: str = Field(..., min_length=1)
    content: str = Field(..., min_length=1, max_length=32_000)


@dataclass
class ModerationJob:
    id: str
    user_id: str
    content: str
    status: str
    attempts: int
    last_error: str | None
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class ModerationService:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._jobs: dict[str, ModerationJob] = {}
        self._policy = RetryPolicy()

    def submit(self, body: ModerationSubmit) -> ModerationJob:
        # Simulate sync classifier: empty-like payload already rejected by Pydantic.
        error_sim = "validation error: disallowed" if "spam" in body.content.lower() else ""
        job_id = str(uuid.uuid4())
        if not error_sim:
            job = ModerationJob(
                id=job_id,
                user_id=body.user_id,
                content=body.content,
                status="accepted",
                attempts=0,
                last_error=None,
            )
            m.MODERATION_SUBMITTED.labels(state=job.status).inc()
        else:
            dec = should_route_to_dlq(error_sim, 0, self._policy)
            st = "dlq" if dec.route_to_dlq else "rejected"
            if dec.route_to_dlq:
                m.MODERATION_SUBMITTED.labels(state="dlq").inc()
            else:
                m.MODERATION_SUBMITTED.labels(state="rejected").inc()
            job = ModerationJob(
                id=job_id,
                user_id=body.user_id,
                content=body.content,
                status=st,
                attempts=1,
                last_error=error_sim,
            )
        with self._lock:
            self._jobs[job_id] = job
        return job

    def get(self, job_id: str) -> ModerationJob | None:
        with self._lock:
            return self._jobs.get(job_id)

    def stats(self) -> dict[str, object]:
        with self._lock:
            total_jobs = len(self._jobs)
            by_status: dict[str, int] = {}
            for job in self._jobs.values():
                by_status[job.status] = by_status.get(job.status, 0) + 1
        return {"total_jobs": total_jobs, "by_status": by_status}


MODERATION = ModerationService()
