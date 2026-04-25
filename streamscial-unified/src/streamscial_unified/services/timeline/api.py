from fastapi import APIRouter, Query

from streamscial_unified.platform.state_query.backends import (
    KsqlDbBackend,
    MaterializedStoreBackend,
    PythonWindowsBackend,
)

router = APIRouter(prefix="/api/v1/timeline", tags=["timeline"])
_BACKENDS = {
    "python_windows": PythonWindowsBackend(),
    "materialized_store": MaterializedStoreBackend(),
    "ksqldb_sql": KsqlDbBackend(),
}

@router.get("/health")
def timeline_health() -> dict[str, str]:
    return {"status": "ok", "service": "timeline"}


@router.get("/backends")
def backends() -> dict[str, dict[str, str]]:
    return {name: backend.health().__dict__ for name, backend in _BACKENDS.items()}


@router.get("/trending")
def trending(backend: str = Query(default="python_windows"), limit: int = Query(default=10, ge=1, le=100)) -> dict:
    active = _BACKENDS.get(backend, _BACKENDS["python_windows"])
    return {"backend": active.name, "items": active.trending(limit)}


@router.get("/profile/{user_id}")
def profile(user_id: str, backend: str = Query(default="materialized_store")) -> dict:
    active = _BACKENDS.get(backend, _BACKENDS["materialized_store"])
    return active.profile(user_id)
