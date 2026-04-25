# Target Project Boundaries

This boundary definition uses `day57` as the primary service decomposition and integrates domain logic from `day18` and `day39`.

## Boundary Model

### Ingress Boundary

- **Primary ingress**: FastAPI gateway (`/api/v1/*`, `/health`, `/ready`, `/metrics`).
- **Legacy ingress**: Flask/SocketIO dashboards mounted through adapters.
- **Rule**: no business logic in gateway; only routing, authn/authz hooks, and contract normalization.

### Domain Service Boundaries

- **Content Service**
  - Owns post creation, edits, and publish event creation.
  - Source blend: day57 content service + day18 posting service transactional flow + day39 content sync contracts.
- **Timeline Service**
  - Owns timeline fanout, ordering policies, trending read APIs, and query routing.
  - Source blend: day14 ordering + day44/day48/day59 trending/query capabilities.
- **Notification Service**
  - Owns user notification generation and delivery event publishing.
  - Source blend: day57 notification service with day18 follower-sync event flow.
- **Moderation Service**
  - Owns moderation requests, policy checks, retry/DLQ outcomes, and failure escalation.
  - Source blend: day19 async moderation + day40 retry/DLQ + day55 ACL-aware service posture.

### Platform Boundaries

- **Kafka Core**: client bootstrap, producer/consumer factories, topic policies.
- **Reliability**: idempotency keys, commit safety, retry/backoff/DLQ.
- **Schema**: registry integration, schema evolution and governance checks.
- **Connect/CDC**: connector lifecycle APIs, CDC pipeline templates and health.
- **State Query**: interactive query store adapters and request routing.
- **Security**: SASL credentials, ACL provisioning, TLS certificate checks.
- **Observability**: logs/metrics/traces and alert reducers.

### Data Ownership Boundaries

- **PostgreSQL**: authoritative relational state (users/content/notifications and connector metadata).
- **Redis**: cache, ephemeral reliability state, and low-latency query indexes.
- **Kafka**: event backbone with contract-first topics and replay capability.
- **Schema Registry / ksqlDB**: schema and SQL-stream read models for trend analytics.

## Integration Contracts

- Every service publishes and consumes events through canonical envelopes.
- Every service exposes health and metrics with a shared schema.
- Every event payload must pass schema compatibility validation before publish.
- Every retry/DLQ decision path must produce observability events.
