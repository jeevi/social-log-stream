# Validation Gates

## Gate 1: Contract Gate

- Input: schema diff and compatibility mode.
- Pass condition: all changed contracts pass compatibility check.
- Implemented in: `validation/gates.py::contract_gate`.

## Gate 2: Runtime Gate

- Input: consumer lag and producer delivery success rate.
- Pass condition: lag under threshold and delivery rate meets minimum.
- Implemented in: `validation/gates.py::runtime_gate`.

## Gate 3: Reliability Gate

- Input: retry success rate and unreplayed DLQ count.
- Pass condition: retries above threshold and unreplayed DLQ below cap.
- Implemented in: `validation/gates.py::reliability_gate`.

## Gate 4: Security Gate

- Input: security mode and resolved profile checks.
- Pass condition: no missing SASL/TLS prerequisites.
- Implemented in: `validation/gates.py::security_gate`.

## Gate 5: Observability Gate

- Input: metric, log, and trace availability booleans.
- Pass condition: all telemetry channels available.
- Implemented in: `validation/gates.py::observability_gate`.
