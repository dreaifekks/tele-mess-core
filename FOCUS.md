# tele-mess-core · Active Focus & Priority Steering

Single-owner, multi-account local-first and self-hosted Telegram archive core (`dreaifekks/tele-mess-core`, Apache-2.0, default branch `master`). Acts as a durable SQLite database, Telegram ingestion runtime, staged Codex/OpenAI-compatible daily analysis pipeline, and token-protected HTTP/MCP control plane for desktop and web clients.

## `Now` — Active Engineering Focus

- **Schema v23 sync & soak stability**: Keep the single-table monotonic `event_seq` message sync model (`src/tele_mess_core/archive/schema.sql`, `migrations.py`, `migrations_v23.py`) rock-solid under long-running single-owner multi-account ingestion, compaction, and client replay.
- **Management-first HTTP & read-only MCP surface**: Maintain a clean, versioned control plane (`contracts.py`, `/manage/api-manifest`, `/openapi.json`, `/docs/api.md`) and read-only `POST /mcp` isolation for companion macOS/web clients and AI agents.
- **Staged daily packaging & analysis pipeline**: Keep daily message packaging, all-origin message points, important-summary generation, local Codex usage-limit checks, optional OpenAI-compatible fallback, durable delayed retries, and Telegram summary delivery reliable and bounded (`daily*.py`, `codex_limits.py`, `openai_fallback.py`).
- **Zero-backend console verification**: Support offline UI inspection and regression checks via `/console?preview=1` (`src/tele_mess_core/server/console_preview.js`) without running a live Telegram account or backend server.

## `Keep` — Preserved Invariants (Do Not Over-Engineer)

- **Single-owner multi-account architecture**: Serve one owner with multiple Telegram accounts; do not introduce multi-tenant auth layers, speculative backward-compatibility shims, or extra SQLite tables/migrations for hypothetical cloud SaaS use cases.
- **Per-thread SQLite connections, per-thread `RLock`, and `flock` coordination**: Keep `ArchiveStore` thread-safe via per-thread SQLite connections + per-thread `RLock` (`threading.local()` in `base.py`, tracked under `self._state_lock`), allow scheduled retention cleanup to run online concurrently, and serialize full-database compaction/upgrade replacement (`acquire_exclusive_maintenance_lock`) and daily worker runs (`DailyWorkerLock`) through exclusive `flock` locks.
- **`contracts.py` single source of truth & `API_CONTRACT_HASH`**: Keep all HTTP route shapes, query/body schemas, and generated docs (`docs/api.md`, `docs/api-agent.md`, `docs/openapi.json`) strictly derived from `src/tele_mess_core/server/contracts.py`. Current frozen hash: `42c5c1037d6d8994`.
- **Read-only `/mcp` & `server.mcp_token` isolation**: `POST /mcp` is strictly read-only and is the sole endpoint accepting `server.mcp_token`. Management/write endpoints require `server.token`.
- **Lazy `telethon` import isolation**: Core CLI inspection, API doc generation, contract checks, and HTTP/test imports must not eagerly import `telethon`.
- **Neutral `server_version` metadata alignment**: Keep `pyproject.toml`, `src/tele_mess_core/__init__.py`, `src/tele_mess_core/server/api.py` (`server_version = "tele-mess-core/0.3.7"`), and `CHANGELOG.md` synchronized for `release.yml`.

## `Parked` — Frozen Design Reserves (`docs/parked/`)

- **External cloud media offloading (R2 / S3 / Google Drive)**: Offloading downloaded Telegram media blobs to object storage or external drives ([docs/parked/cloud-media-and-multi-day-threads.md](docs/parked/cloud-media-and-multi-day-threads.md)).
- **Multi-day cross-package topic state machines**: Linking topics, narratives, or entity threads across multiple daily packages beyond single-day records ([docs/parked/cloud-media-and-multi-day-threads.md](docs/parked/cloud-media-and-multi-day-threads.md)).
- **Multi-tenant hosted auth**: Multi-user RBAC, tenant isolation, or SaaS billing layers remain out of scope for the single-owner core.

## How to Pivot & Conflict Precedence

To shift priorities later, update `Now / Keep / Parked` here and move specs between `docs/active/` and `docs/parked/`.

**Conflict precedence**:
1. `FOCUS.md` (this file)
2. Root `AGENTS.md` and nearest domain `AGENTS.md` (`archive/AGENTS.md`, `telegram/AGENTS.md`, `server/AGENTS.md`)
3. `docs/active/` (authoritative active specifications)
4. `docs/parked/` (frozen design reserves — reference only)
5. `docs/archive/` (historical provenance only)
