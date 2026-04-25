from __future__ import annotations

from fastapi import Header, HTTPException, status


def require_schema_version(
    x_schema_version: str = Header(
        ...,
        alias="x-schema-version",
        description="Schema version for write APIs (contract: unified_ingress_contract.md).",
    ),
) -> str:
    ver = (x_schema_version or "").strip()
    if not ver:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="x-schema-version header is required and must be non-empty",
        )
    return ver


def optional_bearer(authorization: str | None = Header(default=None, alias="Authorization")) -> str | None:
    """Auth-hook placeholder: pass-through Authorization for future JWT/API-key validation."""
    return authorization
