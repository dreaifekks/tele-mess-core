# Telegram Runtime Guidance (`src/tele_mess_core/telegram/`)

Applies to `src/tele_mess_core/telegram/`.

## Core Domain Invariants

- **Lazy `telethon` import isolation**: Never import `telethon` at module top level in ways that break core CLI commands, `generate-api-docs`, contract tests, or `test_imports.py` when `telethon` is not installed or mocked. Import `telethon` lazily inside runtime/auth/client helpers.
- **Account lifecycle & fencing**: Every account runtime (`account_runtime.py`, `manager.py`) must respect generation/fencing state and account deletion transitions so stopped or deleted accounts cannot commit stale messages, cursors, or media records.
- **Classified operational errors**: Map Telethon and transport exceptions through `classify_telegram_exception` / `TelegramOperationError` (`runtime.py`) so auth errors, flood waits, and transient disconnects are handled consistently by retries and management APIs.
- **Bounded backfill & media queues**: Keep backfill (`ingest_backfill.py`) and media download (`ingest_media.py`) decoupled behind queue leases and effective backup policies; never silently bypass `default_disabled_backup_policy` or per-origin caps.
- **Safe Markdown summary delivery**: Route outbound daily summary messages through `split_telegram_markdown` and `telegram_markdown_for_send` (`delivery.py`) to respect Telegram length limits and formatting constraints.
- **Preserve import & mock seams**: Keep existing class names and module attributes stable for `unittest.mock.patch` targets across `tests/test_telegram_*.py` and `tests/test_runtime_manager.py`.

## Mandatory Step-In Specification Routing

Before modifying auth flows, ingestion, backfill, or delivery behavior, read the matching document:

- Local runtime modes, login flow, and session isolation -> [../../../docs/active/local-mode.md](../../../docs/active/local-mode.md)
- Long-running server deployment and multi-account operation -> [../../../docs/active/server-mode.md](../../../docs/active/server-mode.md)
- Daily summary delivery rules and outbox semantics -> [../../../docs/active/daily-packaging.md](../../../docs/active/daily-packaging.md)

## Canonical Primitives & Test Harness Map

| Module | Canonical Classes / Functions | Responsibility & Test Harness |
|---|---|---|
| `telegram/runtime.py` | `TelegramOperationError`, `classify_telegram_exception` | Shared Telegram exception classification and typed runtime errors (`_telegram_test_fixtures.py`). |
| `telegram/auth.py` | `TelegramAuthService` | Login code, 2FA password, and session authorization state machine (`test_telegram_auth.py`). |
| `telegram/account_runtime.py` | `TelegramAccountRuntime` | Per-account client lifecycle, event loop supervision, and fencing (`test_telegram_account_fencing.py`, `test_runtime_manager.py`). |
| `telegram/manager.py` | `TelegramRuntimeManager` | Multi-account runtime coordinator, start/stop/delete orchestration, and health reporting (`test_runtime_manager.py`, `test_telegram_account_deletion.py`). |
| `telegram/discovery.py` | `TelegramDiscoveryService` | Dialog/origin discovery, participant metadata refresh, and origin sync (`test_telegram_discovery.py`). |
| `telegram/ingest.py` | `CaptureTarget`, `TelegramArchiveService` | Live message capture, normalization, and archive dispatch (`test_telegram_ingest.py`, `_telegram_test_fixtures.py`). |
| `telegram/ingest_backfill.py` | Backfill mixin helpers | Historical cursor-based backfill scheduling and bounded batching (`test_telegram_ingest_backfill.py`). |
| `telegram/ingest_media.py` | Media download mixin helpers | Lease-fenced media fetching, size/extension caps, and storage writes (`test_telegram_ingest_media.py`). |
| `telegram/delivery.py` | `TelegramSummaryDeliveryService`, `split_telegram_markdown`, `telegram_markdown_for_send` | Outbox-backed daily summary delivery and Telegram Markdown splitting (`test_telegram_delivery.py`). |
