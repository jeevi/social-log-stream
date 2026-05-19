# Streamscial Unified

This directory is the single-project integration target for the full **60-day** course. In this repository you have `day1` through `day5` at the repo root; lesson folders **`day6` through `day60`** live in the companion repository **streamscial-p** (for example `~/git/streamscial-p`, alongside this checkout).

## Service Boundaries

- `gateway`: unified ingress (FastAPI primary), routing to service APIs and legacy adapters.
- `services/content`: post creation and content events (day18/day39/day57 baseline).
- `services/timeline`: timeline fanout, ordering, and trending query APIs (day14/day44/day48/day59 baseline).
- `services/notification`: notification workflow and delivery orchestration (day57 baseline with day18 flows).
- `services/moderation`: moderation and policy pipelines (day19/day40/day55 baseline).

## Platform Modules

- `platform/kafka`: producer/consumer bootstrap, topic admin, shared client config.
- `platform/reliability`: retries, DLQ policies, idempotency, offset safety.
- `platform/schema`: schema registry integration, compatibility validation, governance checks.
- `platform/connect`: connector lifecycle, CDC hooks, connect health interfaces.
- `platform/state_query`: materialized state access, interactive queries, query routing.
- `platform/security`: SASL, ACL, TLS policy and runtime validation hooks.
- `platform/observability`: metrics, structured logging, traces, alert aggregation.

## Source-of-Truth Mapping

Canonical source mapping and day classification live in:

- `docs/day_capability_matrix.csv`
- `docs/platform_extraction_order.md`
- `docs/unified_ingress_contract.md`

## Execution Principle

Each feature is merged into a shared module once, then consumed by service APIs.
Legacy per-day lesson folders remain unchanged in their respective repos (`day1`–`day5` here; `day6`–`day60` in **streamscial-p**) and act as source references during migration.
