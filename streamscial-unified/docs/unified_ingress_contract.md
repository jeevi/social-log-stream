# Unified Ingress Contract

## Objective

Provide one API surface while preserving legacy dashboard compatibility.

## Route Structure

- `/health`: liveness probe
- `/ready`: readiness probe
- `/metrics`: metrics endpoint (placeholder contract)
- `/api/v1/content/*`: content service routes
- `/api/v1/timeline/*`: timeline and trending query routes
- `/api/v1/notifications/*`: notification routes
- `/api/v1/moderation/*`: moderation routes
- `/legacy/*`: adapter namespace for existing Flask/SocketIO dashboards

## Compatibility Strategy

1. Introduce route parity adapters under `/legacy/<day-module>`.
2. Keep payload shape stable while moving internals to shared platform modules.
3. Add deprecation headers to legacy paths when equivalent `/api/v1/*` route exists.
4. Migrate dashboards incrementally to `/api/v1/*` data contracts.

## Cross-Cutting Ingress Rules

- Standard error envelope:
  - `code`: stable machine-readable code
  - `message`: human-readable summary
  - `correlation_id`: request trace key
- Required request headers:
  - `x-correlation-id` (gateway sets if missing)
  - `x-schema-version` for schema-bound write routes
- Health checks are non-authenticated; all service routes are auth-hook ready.
