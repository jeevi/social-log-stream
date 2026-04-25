# Stateful Query Consolidation

## Target

Expose one timeline/trending query surface while supporting multiple execution backends.

## Backends

- `python_windows` (day44 + day48): custom windowed trending processors.
- `materialized_store` (day45 + day49): local state-store lookup and recovery-aware reads.
- `ksqldb_sql` (day59): SQL-based materialized view queries.

## Unified API Contract

- `GET /api/v1/timeline/trending?backend=<backend>&limit=<n>`
- `GET /api/v1/timeline/profile/<user_id>?backend=<backend>`
- `GET /api/v1/timeline/backends`

## Merge Rules

1. Query API returns normalized response shape regardless of backend.
2. Backends must implement health + capability metadata.
3. Interactive query routing (day48) is applied before fallback to local store.
4. Fault restore metadata (day49) is included in backend health response.
