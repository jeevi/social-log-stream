# Platform Extraction Order

This file is the implementation order for shared modules in the merged project.

## Wave 1: Kafka Core

- Source days: `day2`, `day10`, `day39`
- Output module: `src/streamscial_unified/platform/kafka/core.py`
- Extract in order:
  1. Bootstrap/config shape and client factory
  2. Topic policy and admin helpers
  3. Producer/consumer constructor wrappers
  4. Shared serialization and header injection hooks

## Wave 2: Reliability

- Source days: `day7`, `day8`, `day10`, `day25`, `day40`
- Output module: `src/streamscial_unified/platform/reliability/policies.py`
- Extract in order:
  1. Idempotency key contract
  2. Commit safety and offset coordination
  3. Retry/backoff classifier
  4. DLQ routing and replay hooks

## Wave 3: Schema

- Source days: `day27`, `day29`, `day58`
- Output module: `src/streamscial_unified/platform/schema/governance.py`
- Extract in order:
  1. Schema subject naming policy
  2. Registry client abstraction
  3. Compatibility gate checks
  4. Governance report contracts

## Wave 4: Connect + CDC

- Source days: `day33`, `day35`, `day36`, `day37`, `day38`, `day39`
- Output module: `src/streamscial_unified/platform/connect/lifecycle.py`
- Extract in order:
  1. Connector CRUD lifecycle API
  2. Health and task state aggregation
  3. Source/sink template registry
  4. CDC deployment presets

## Wave 5: Observability Integration

- Source days: `day36`, `day51`, `day52`, `day53`
- Output module: `src/streamscial_unified/platform/observability/telemetry.py`
- Extract in order:
  1. Unified metric names and labels
  2. Structured logging schema
  3. Alert reduction and severity mapping
  4. Service-level metric adapters
