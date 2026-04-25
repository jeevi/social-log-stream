# Security and Hardening Phases

## Phase A: Authentication (day54 baseline)

- Add SASL profile definitions and credential retrieval hooks.
- Enforce per-environment security protocol settings.
- Validate that producer/consumer configs include required auth fields.

## Phase B: Authorization (day55 baseline)

- Define ACL intents per service (`read`, `write`, `admin`).
- Generate service-principal ACL bundles by topic namespace.
- Validate ACL coverage before deployment.

## Phase C: Transport Encryption (day56 baseline)

- Require TLS profile for all non-local environments.
- Validate cert/key/ca paths and basic expiry windows.
- Block startup when TLS profile is selected but cert assets are missing.

## Phase D: Operational Hardening (day60 baseline)

- Add deployment stage model (`blue`, `green`, `canary`).
- Add failover policy metadata and RTO/RPO target tracking.
- Add capacity guardrails for throughput, lag, and error budget.
