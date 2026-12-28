# Server, API Contracts, Console & Daily Pipeline Guidance (`src/tele_mess_core/server/` & `daily*.py`)

Applies to `src/tele_mess_core/server/` and the staged daily analysis pipeline (`src/tele_mess_core/daily*.py`, `codex_limits.py`, `openai_fallback.py`).

## Core Domain Invariants

- **`contracts.py` single source of truth & frozen `API_CONTRACT_HASH`**: Every HTTP endpoint, query param, request/response schema, and generated artifact (`docs/api.md`, `docs/api-agent.md`, `docs/openapi.json`) is generated from `src/tele_mess_core/server/contracts.py`. Do not change endpoint shapes or `API_CONTRACT_HASH` (`42c5c1037d6d8994`) unintentionally; always run `make gen-docs` and `make check-docs` after contract edits.
- **Release `server_version` alignment**: `src/tele_mess_core/server/api.py` must keep `server_version = "tele-mess-core/0.3.7"` aligned with `pyproject.toml` and `src/tele_mess_core/__init__.py` so `.github/workflows/release.yml` metadata checks pass.
- **Auth & read-only `/mcp` token isolation**: Token-protected endpoints accept `Authorization: Bearer <server.token>` or `X-Api-Token: <server.token>`. Public local endpoints are limited to `/`, `/console`, `/openapi.json`, and `/docs/api.md`. `POST /mcp` is strictly read-only (7 tools in `server/mcp.py`) and is the **only** endpoint accepting `server.mcp_token`.
- **Zero-backend console preview (`/console?preview=1`)**: Changes to `console.html` or `console_app.js` must remain compatible with `console_preview.js` so the full UI can be reviewed offline via `/console?preview=1` without a live Telegram account or backend server.
- **Bounded staged daily pipeline & process reaping**: Daily job workers (`daily_jobs.py`) hold `DailyWorkerLock` (`flock`), check Codex rate limits (`codex_limits.py`), fall back to optional OpenAI-compatible requests (`openai_fallback.py`) when configured, persist delayed retries durably, and reap timed-out subprocesses cleanly.
- **Preserve import & mock seams**: Keep `server/api.py`, `daily.py`, and `daily_providers.py` re-exports/attributes intact so callers and `unittest.mock.patch` tests keep working cleanly.

## Mandatory Step-In Specification Routing

Before modifying HTTP routes, MCP tools, console views, or daily packaging/AI behavior, read the matching document:

- Human-readable API contract -> [../../../docs/api.md](../../../docs/api.md)
- Agent quick API reference -> [../../../docs/api-agent.md](../../../docs/api-agent.md)
- Read-only MCP tool contract & `mcp_token` isolation -> [../../../docs/active/mcp.md](../../../docs/active/mcp.md)
- Server deployment & client sync -> [../../../docs/active/server-mode.md](../../../docs/active/server-mode.md)
- Daily packaging, Codex limits, OpenAI fallback & delivery -> [../../../docs/active/daily-packaging.md](../../../docs/active/daily-packaging.md)
- Release validation & PyPI publishing -> [../../../docs/active/releasing.md](../../../docs/active/releasing.md)

## Canonical Primitives & Test Harness Map

| Module | Canonical Classes / Functions | Responsibility & Test Harness |
|---|---|---|
| `server/contracts.py` | `ApiParam`, `ApiEndpoint`, `validate_request_payload`, `validate_query_params`, `parse_query_params`, `validate_schema_value`, `api_manifest` | Single source of truth for HTTP endpoints, `API_CONTRACT_VERSION`, `API_CONTRACT_HASH`, and validation (`test_api_contracts.py`). |
| `server/contracts_schemas.py` | `SCHEMAS` | Shared JSON Schema definitions for requests and responses (`test_api_contracts.py`). |
| `server/contracts_docs.py` | `openapi_document`, `markdown_document`, `agent_markdown_document`, `openapi_json` | Generates `docs/openapi.json`, `docs/api.md`, and `docs/api-agent.md` (`test_api_contracts.py`). |
| `server/api.py` | `ApiError`, `SyncApiServer` | HTTP server core, auth gating, `server_version`, routing, and sync handlers (`test_sync_api.py`, `test_sync_api_telegram_ops.py`). |
| `server/api_management.py` | Management route handlers | Account, origin, policy, retention, and daily-job management endpoints (`test_sync_api_telegram_ops.py`). |
| `server/api_presenters.py` | Response serialization helpers | Neutral JSON formatting and presenter functions for API responses (`test_sync_api.py`). |
| `server/mcp.py` | `McpTool`, `handle_mcp_request` | Read-only JSON-RPC MCP endpoint (7 tools) with `server.mcp_token` isolation (`test_mcp.py`). |
| `server/console.py` | `console_html` | Serves the built-in HTML/JS console bundle (`test_sync_api.py`). |
| `server/console.html` | Console markup & styles | Built-in web management console shell (`/console`). |
| `server/console_app.js` | Console client runtime | Live API client, contract hash tracking (`teleMessApiContractHash`), and UI logic. |
| `server/console_preview.js` | Offline preview runtime | Zero-backend mock API & fixture layer for `/console?preview=1`. |
| `daily.py` | Daily module facade | Stable public re-export seam for daily pipeline helpers (`test_daily.py`, `_daily_test_fixtures.py`). |
| `daily_types.py` | `DailyJobInterrupted`, `DailyJobLeaseLost`, `DailyJobCancelled`, `AiProviderError`, `AiProviderRuntimeState`, `AiProviderResult`, `TagGroup`, `parse_tags`, `normalize_tag`, `parse_tag_groups` | Typed errors, provider states, and tag parsing (`test_daily.py`, `test_daily_providers.py`). |
| `daily_package.py` | `build_daily_package` | Deterministic daily archive packaging and media reference extraction (`test_daily.py`). |
| `daily_prompts.py` | Prompt builders | Structured prompt assembly for message points and important summaries (`test_daily.py`). |
| `daily_providers.py` | Provider runners & dispatch | Local Codex execution, fallback orchestration, and subprocess reaping (`test_daily_providers.py`, `_daily_test_fixtures.py`). |
| `daily_summary.py` | `run_daily_summary`, `daily_summary_delivery_state`, `resolve_daily_summary_delivery`, `update_daily_summary_delivery`, `format_combined_daily_summary`, `can_reconstruct_daily_summary`, `reconstruct_daily_summary_markdown`, `update_daily_package_schedule`, `install_daily_package_timer`, `read_run_content` | End-to-end daily summary execution, reconstruction, scheduling, and delivery state (`test_daily.py`, `test_daily_jobs.py`). |
| `daily_jobs.py` | `DailyJobWorkerStopping`, `DailyJobCliInterrupted`, `DailyWorkerLock`, `enqueue_daily_summary_job`, `wait_for_daily_summary_job`, `run_daily_summary_job_from_cli`, `DailyJobWorker` | Durable queued daily job execution, locking, CLI waits, and cancellation (`test_daily_jobs.py`, `test_daily_jobs_cli.py`). |
| `codex_limits.py` | `CodexRateLimitStatus`, `codex_app_server_command`, `read_codex_rate_limit_status`, `classify_codex_rate_limits` | Local Codex rate-limit probing and classification (`test_codex_limits.py`). |
| `openai_fallback.py` | `FallbackRequestError`, `run_request`, `main` | Optional OpenAI-compatible usage-limit fallback client (`test_openai_fallback.py`). |
