# Parked: Cloud Media Offloading, Multi-Day Topic Threads & Multi-Tenant Auth

Status: **Parked** (frozen design reserve under [../../FOCUS.md](../../FOCUS.md)). Do not implement these capabilities in core without first updating `FOCUS.md`.

## 1. External Cloud Media Offloading (R2 / S3 / Google Drive)

- **Idea**: Offload archived Telegram media blobs from local disk to external object storage (Cloudflare R2, S3-compatible buckets, or Google Drive) while retaining pointer records in SQLite.
- **Why parked**: The single-owner local-first and self-hosted baseline already handles bounded media downloads, size/extension caps, retention cleanup (`media_cleanup.py`), and disk compaction safely on local storage. Adding cloud storage credentials, upload retries, and signed URL proxying would widen the failure surface and secret footprint unnecessarily.

## 2. Multi-Day Cross-Package Topic State Machines

- **Idea**: Maintain persistent cross-day topic graphs, narrative threads, and evolving summaries that span multiple daily packages.
- **Why parked**: Current daily packaging (`daily_package.py`, `daily_summary.py`) intentionally treats each day as a deterministic, reconstructible unit with queryable message points and stored summary records. Cross-day state machines belong in optional downstream clients or future post-soak experiments rather than the archive core.

## 3. Multi-Tenant Hosted Auth

- **Idea**: Multi-user RBAC, per-tenant database partitioning, OAuth account provisioning, or hosted SaaS billing layers.
- **Why parked**: `tele-mess-core` is strictly a single-owner, multi-Telegram-account archive core authenticated via `server.token` and isolated read-only `server.mcp_token`.
