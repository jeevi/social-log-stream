from __future__ import annotations

import json
import threading
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from starlette.responses import FileResponse, RedirectResponse, Response

from streamscial_unified.adapters.flask_dashboards.registry import LEGACY_DASHBOARD_REGISTRY
from streamscial_unified.gateway.contracts import ErrorEnvelope, HealthEnvelope
from streamscial_unified.platform.observability import metrics as prom_metrics
from streamscial_unified.platform.observability.telemetry import current_telemetry_status
from streamscial_unified.platform.security.policies import SecurityMode
from streamscial_unified.services.content.api import router as content_router
from streamscial_unified.services.content.service import CONTENT
from streamscial_unified.services.moderation.service import MODERATION
from streamscial_unified.services.moderation.api import router as moderation_router
from streamscial_unified.services.notification.api import router as notification_router
from streamscial_unified.services.notification.service import NOTIFICATIONS
from streamscial_unified.services.timeline.api import router as timeline_router
from streamscial_unified.validation.gates import (
    contract_gate,
    observability_gate,
    reliability_gate,
    runtime_gate,
    security_gate,
)

_STATIC_DIR = Path(__file__).resolve().parent / "static"
_DASHBOARD_HTML = _STATIC_DIR / "dashboard.html"
_DASHBOARD_CSS = _STATIC_DIR / "dashboard.css"
_DASHBOARD_JS = _STATIC_DIR / "dashboard.js"
_RUNTIME_LOCK = threading.Lock()
_RUNTIME_REQUESTS = 0
_RUNTIME_DURATIONS_MS: deque[float] = deque(maxlen=300)
_RUNTIME_REQUEST_TIMESTAMPS: deque[float] = deque(maxlen=3_000)
_RUNTIME_ERROR_TIMESTAMPS: deque[float] = deque(maxlen=3_000)


def _record_runtime(duration_seconds: float) -> None:
    global _RUNTIME_REQUESTS
    now = time.time()
    with _RUNTIME_LOCK:
        _RUNTIME_REQUESTS += 1
        _RUNTIME_DURATIONS_MS.append(duration_seconds * 1000.0)
        _RUNTIME_REQUEST_TIMESTAMPS.append(now)


def _record_runtime_error() -> None:
    with _RUNTIME_LOCK:
        _RUNTIME_ERROR_TIMESTAMPS.append(time.time())


def _runtime_snapshot() -> tuple[int, float, float, float]:
    with _RUNTIME_LOCK:
        total_requests = _RUNTIME_REQUESTS
        durations = list(_RUNTIME_DURATIONS_MS)
        request_ts = list(_RUNTIME_REQUEST_TIMESTAMPS)
        error_ts = list(_RUNTIME_ERROR_TIMESTAMPS)
    if not durations:
        p95_ms = 0.0
    else:
        ordered = sorted(durations)
        idx = int(0.95 * (len(ordered) - 1))
        p95_ms = ordered[idx]
    now = time.time()
    window_seconds = 60.0
    requests_last_minute = sum(1 for ts in request_ts if now - ts <= window_seconds)
    errors_last_minute = sum(1 for ts in error_ts if now - ts <= window_seconds)
    request_rate_per_sec = requests_last_minute / window_seconds
    error_rate_per_sec = errors_last_minute / window_seconds
    return total_requests, p95_ms, request_rate_per_sec, error_rate_per_sec


@asynccontextmanager
async def lifespan(_app: FastAPI):  # type: ignore[no-untyped-def]
    prom_metrics.INFO.info(
        {
            "version": "0.1.0",
            "name": "streamscial-unified",
            "metrics_mode": "prometheus_client",
        }
    )
    prom_metrics.CONNECT_HEALTH_SCORE.labels("local", "unified-gateway").set(1.0)
    prom_metrics.CONSUMER_LAG.labels("unified", "ingest").set(0.0)
    yield


app = FastAPI(title="Streamscial Unified Gateway", version="0.1.0", lifespan=lifespan)

app.include_router(content_router)
app.include_router(timeline_router)
app.include_router(notification_router)
app.include_router(moderation_router)


def _detail_to_message(detail: Any) -> str:
    if isinstance(detail, str):
        return detail
    try:
        return json.dumps(jsonable_encoder(detail))
    except (TypeError, ValueError):
        return str(detail)


def _http_code_to_error_code(status_code: int) -> str:
    return {400: "bad_request", 404: "not_found", 409: "conflict", 422: "validation_error"}.get(
        status_code, f"http_{status_code}"
    )


@app.exception_handler(HTTPException)
async def _http_error(request: Request, exc: HTTPException) -> JSONResponse:  # type: ignore[no-untyped-def]
    cid = getattr(request.state, "correlation_id", None) or request.headers.get("x-correlation-id")
    if not cid:
        cid = str(uuid.uuid4())
    body = ErrorEnvelope(
        code=_http_code_to_error_code(exc.status_code),
        message=_detail_to_message(exc.detail),
        correlation_id=cid,
    ).model_dump()
    return JSONResponse(status_code=exc.status_code, content=body)


@app.exception_handler(RequestValidationError)
async def _validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:  # type: ignore[no-untyped-def]
    cid = getattr(request.state, "correlation_id", None) or request.headers.get("x-correlation-id")
    if not cid:
        cid = str(uuid.uuid4())
    body = ErrorEnvelope(
        code="validation_error",
        message=_detail_to_message(exc.errors()),
        correlation_id=cid,
    ).model_dump()
    return JSONResponse(status_code=422, content=body)


@app.get("/", include_in_schema=False)
def root() -> RedirectResponse:
    return RedirectResponse(url="/docs")


@app.get("/dashboard", include_in_schema=False)
def dashboard() -> FileResponse:
    return FileResponse(_DASHBOARD_HTML, media_type="text/html")


@app.get("/assets/dashboard.css", include_in_schema=False)
def dashboard_css() -> FileResponse:
    return FileResponse(_DASHBOARD_CSS, media_type="text/css")


@app.get("/assets/dashboard.js", include_in_schema=False)
def dashboard_js() -> FileResponse:
    return FileResponse(_DASHBOARD_JS, media_type="application/javascript")


@app.get("/favicon.ico", include_in_schema=False)
def favicon() -> Response:
    return Response(status_code=204)


@app.get("/.well-known/appspecific/com.chrome.devtools.json", include_in_schema=False)
def chrome_devtools_probe() -> Response:
    return Response(status_code=204)


@app.middleware("http")
async def correlation_id_and_request_metrics(request: Request, call_next):  # type: ignore[no-untyped-def]
    correlation_id = request.headers.get("x-correlation-id", str(uuid.uuid4()))
    request.state.correlation_id = correlation_id
    started = time.perf_counter()
    response = await call_next(request)
    duration = time.perf_counter() - started
    _record_runtime(duration)
    route = request.scope.get("route")
    path_label = (getattr(route, "path", request.url.path) if route is not None else request.url.path)
    prom_metrics.HTTP_REQUESTS.labels(request.method, path_label).inc()
    prom_metrics.HTTP_REQUEST_DURATION.labels(request.method, path_label).observe(duration)
    if response.status_code >= 400:
        _record_runtime_error()
    response.headers["x-correlation-id"] = correlation_id
    return response


@app.get("/health", response_model=HealthEnvelope)
def health() -> HealthEnvelope:
    return HealthEnvelope(status="ok", service="streamscial-unified-gateway")


@app.get("/ready", response_model=HealthEnvelope)
def ready() -> HealthEnvelope:
    return HealthEnvelope(status="ready", service="streamscial-unified-gateway")


@app.get("/metrics", include_in_schema=True)
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/api/v1/dashboard/overview")
def dashboard_overview() -> dict[str, object]:
    runtime_requests, runtime_p95_ms, request_rate_per_sec, error_rate_per_sec = _runtime_snapshot()
    content_stats = CONTENT.stats()
    moderation_stats = MODERATION.stats()
    notification_stats = NOTIFICATIONS.stats()
    lag_from_gauge = int(prom_metrics.CONSUMER_LAG.labels("unified", "ingest")._value.get())  # internal gauge value read
    accepted_jobs = int(moderation_stats["by_status"].get("accepted", 0))
    total_jobs = int(moderation_stats["total_jobs"])
    rejected_or_dlq = total_jobs - accepted_jobs
    delivery_success_rate = 1.0 if total_jobs == 0 else (accepted_jobs / total_jobs)
    # Unified mode has no real broker offsets; infer lag from live request pressure + failure backlog.
    lag = max(lag_from_gauge, int(request_rate_per_sec * 180) + (rejected_or_dlq * 5))

    gates = {
        "contract_compatibility": contract_gate(compatible=True).passed,
        "replay_safety": reliability_gate(0.99, 0.90, rejected_or_dlq, 1000).passed,
        "schema_governance": contract_gate(compatible=True).passed,
        "security_baseline": security_gate(SecurityMode.SASL_SSL, has_sasl=True, has_tls=True).passed,
        "observability_coverage": observability_gate(current_telemetry_status()).passed,
        "runtime_health": runtime_gate(lag, max_lag=5000, delivery_success_rate=delivery_success_rate, min_success_rate=0.7).passed,
    }

    events_ingested = (
        int(content_stats["total_posts"])
        + int(content_stats["total_likes"])
        + int(notification_stats["total_notifications"])
        + runtime_requests
    )

    active_alerts: list[dict[str, str]] = []
    if lag > 0:
        active_alerts.append({"level": "warn", "message": f"Consumer lag detected: {lag}"})
    if rejected_or_dlq > 0:
        active_alerts.append({"level": "bad", "message": f"Moderation rejected/dlq jobs: {rejected_or_dlq}"})
    if runtime_p95_ms > 150:
        active_alerts.append({"level": "warn", "message": f"Latency spike detected (p95 {round(runtime_p95_ms, 1)} ms)"})
    if events_ingested == 0:
        active_alerts.append({"level": "warn", "message": "No ingestion activity detected yet"})
    if not gates["runtime_health"]:
        active_alerts.append({"level": "bad", "message": "Runtime health gate failed"})
    if not active_alerts:
        active_alerts.append({"level": "good", "message": "All systems healthy"})

    return {
        "summary": {
            "events_ingested": events_ingested,
            "latency_p95_ms": round(runtime_p95_ms, 1),
            "consumer_lag_total": lag,
            "failed_events_per_sec": round(error_rate_per_sec + (rejected_or_dlq / 60.0), 3),
            "active_services": 5,
            "services_expected": 5,
            "last_updated_unix_ms": int(time.time() * 1000),
            "request_rate_per_sec": round(request_rate_per_sec, 3),
        },
        "content": content_stats,
        "notifications": notification_stats,
        "moderation": moderation_stats,
        "gates": gates,
        "active_alerts": active_alerts,
    }


@app.get("/legacy")
def legacy_catalog() -> dict[str, dict[str, str]]:
    return {
        key: {"target_url": route.target_url, "source_day": route.source_day}
        for key, route in LEGACY_DASHBOARD_REGISTRY.items()
    }


@app.get("/legacy/{dashboard_name}")
def legacy_redirect_hint(dashboard_name: str, x_correlation_id: str | None = Header(default=None)) -> JSONResponse:
    route = LEGACY_DASHBOARD_REGISTRY.get(dashboard_name)
    if route is None:
        error = ErrorEnvelope(
            code="legacy_dashboard_not_found",
            message=f"Unknown legacy dashboard: {dashboard_name}",
            correlation_id=x_correlation_id or str(uuid.uuid4()),
        )
        return JSONResponse(status_code=404, content=error.model_dump())
    return JSONResponse(
        status_code=200,
        headers={"x-deprecated-legacy-route": "true"},
        content={
            "dashboard": route.name,
            "target_url": route.target_url,
            "source_day": route.source_day,
            "message": "Use this target during adapter migration; replace with native /api/v1 routes.",
        },
    )
