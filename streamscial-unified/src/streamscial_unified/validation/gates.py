from __future__ import annotations

from dataclasses import dataclass

from streamscial_unified.platform.observability.telemetry import TelemetryStatus
from streamscial_unified.platform.security.policies import (
    SaslProfile,
    SecurityMode,
    TlsProfile,
    validate_security_config,
)


@dataclass(slots=True)
class GateResult:
    passed: bool
    reason: str


def contract_gate(compatible: bool) -> GateResult:
    if compatible:
        return GateResult(True, "schema compatibility checks passed")
    return GateResult(False, "schema compatibility checks failed")


def runtime_gate(consumer_lag: int, max_lag: int, delivery_success_rate: float, min_success_rate: float) -> GateResult:
    if consumer_lag > max_lag:
        return GateResult(False, "consumer lag above threshold")
    if delivery_success_rate < min_success_rate:
        return GateResult(False, "producer delivery success rate below threshold")
    return GateResult(True, "runtime thresholds satisfied")


def reliability_gate(retry_success_rate: float, min_retry_success_rate: float, unreplayed_dlq_count: int, max_unreplayed_dlq: int) -> GateResult:
    if retry_success_rate < min_retry_success_rate:
        return GateResult(False, "retry success rate below threshold")
    if unreplayed_dlq_count > max_unreplayed_dlq:
        return GateResult(False, "unreplayed DLQ count above threshold")
    return GateResult(True, "reliability thresholds satisfied")


def security_gate(mode: SecurityMode, has_sasl: bool, has_tls: bool) -> GateResult:
    sasl_profile = SaslProfile(mechanism="SCRAM-SHA-512", username="svc", password="secret") if has_sasl else None
    tls_profile = TlsProfile(ca_path="/tmp/ca.pem", cert_path="/tmp/cert.pem", key_path="/tmp/key.pem") if has_tls else None
    errors = validate_security_config(mode, sasl=sasl_profile, tls=tls_profile)
    if errors:
        return GateResult(False, "; ".join(errors))
    return GateResult(True, "security prerequisites satisfied")


def observability_gate(telemetry: TelemetryStatus) -> GateResult:
    if telemetry.all_green():
        return GateResult(True, "metrics, logs, traces, and alerts are all available")
    return GateResult(False, "missing one or more telemetry channels")
