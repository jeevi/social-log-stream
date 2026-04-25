from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class SecurityMode(str, Enum):
    PLAINTEXT = "PLAINTEXT"
    SASL_PLAINTEXT = "SASL_PLAINTEXT"
    SASL_SSL = "SASL_SSL"
    SSL = "SSL"


@dataclass(slots=True)
class SaslProfile:
    mechanism: str
    username: str
    password: str


@dataclass(slots=True)
class TlsProfile:
    ca_path: str
    cert_path: str
    key_path: str


@dataclass(slots=True)
class AclIntent:
    principal: str
    topic: str
    operation: str


def validate_security_config(mode: SecurityMode, sasl: SaslProfile | None, tls: TlsProfile | None) -> list[str]:
    errors: list[str] = []
    if mode in {SecurityMode.SASL_PLAINTEXT, SecurityMode.SASL_SSL} and sasl is None:
        errors.append("SASL mode requires sasl profile")
    if mode in {SecurityMode.SSL, SecurityMode.SASL_SSL} and tls is None:
        errors.append("TLS mode requires tls profile")
    return errors
