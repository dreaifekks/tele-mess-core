# Archive & Maintenance Guidance (`src/tele_mess_core/archive/`)

Applies to `src/tele_mess_core/archive/` and database maintenance helpers (`src/tele_mess_core/maintenance*.py`).

## Core Domain Invariants

- **Frozen SQLite Schema v23**: Keep `schema.sql` and legacy migrations (`13..23` across `migrations.py` and `migrations_v23.py`) intact. Do not add new tables or schema migrations unless explicitly planned in `FOCUS.md`.
- **Single-table monotonic `event_seq` sync**: Message incremental sync (`/sync/messages`) relies on monotonically increasing `event_seq` values assigned in `messages_sync.py`. Never reset, reuse, or skip sequence assignment invariants when editing message upserts or deletions.
- **Per-thread SQLite connections + per-thread `RLock`**: `ArchiveStore` keeps per-thread SQLite connections and a per-thread `RLock` in `threading.local()` (`self._local` in `base.py`), registering opened connections under `self._state_lock` while holding a shared `fcntl.flock` on `.<db>.maintenance.lock` so multi-threaded HTTP reads and background ingestion writes never share raw `sqlite3.Connection` objects across threads.
- **Shared runtime vs exclusive compaction locking (`flock`)**: Live writable `ArchiveStore` instances hold a shared `fcntl.flock` (`LOCK_SH`) on `.<db>.maintenance.lock`, while offline full-database schema upgrade and VACUUM replacement (`upgrade_and_compact_database` in `maintenance.py`) acquires the exclusive maintenance lock (`LOCK_EX`). Scheduled retention pruning (`cleanup_message_raw_json`, `cleanup_daily_packages`, `cleanup_media_files`) runs online concurrently alongside live ingestion.
- **Media & daily job lease fencing**: Claim/heartbeat/complete/retry transitions in `media_queue*.py` and `daily_runs_jobs.py` must enforce lease ownership and fencing tokens so stale workers cannot overwrite newer state.
- **Preserve import & mock seams**: Keep `ArchiveStore` composed from its mixins in `store.py` and preserve existing module attribute paths relied on by callers and `unittest.mock.patch` tests.

## Mandatory Step-In Specification Routing

Before changing schema, sync cursors, retention, or job persistence, read the matching document:

- Local workspace paths, SQLite placement, and runtime boundaries -> [../../../docs/active/local-mode.md](../../../docs/active/local-mode.md)
- Server deployment, retention timers, and sync contract -> [../../../docs/active/server-mode.md](../../../docs/active/server-mode.md)
- Daily package runs, message points, summaries, and durable job queues -> [../../../docs/active/daily-packaging.md](../../../docs/active/daily-packaging.md)
- HTTP sync endpoint shapes -> [../../../docs/api.md](../../../docs/api.md)

## Canonical Primitives & Test Harness Map

| Module | Canonical Classes / Functions | Responsibility & Test Harness |
|---|---|---|
| `archive/schema.sql` | Schema v23 DDL | Canonical SQLite table, index, and trigger definitions (`test_archive_migration_and_sync.py`, `test_archive_migrations_legacy.py`). |
| `archive/base.py` | `ArchiveBaseMixin` | Per-thread SQLite connection management, `RLock` coordination, WAL pragmas, and transaction helpers (`_storage_test_fixtures.py`). |
| `archive/store.py` | `ArchiveStore` | Unified store facade composing all archive mixins (`test_archive_store.py`, `_storage_test_fixtures.py`). |
| `archive/migrations.py` | `apply_migrations`, `ensure_legacy_pre_v22_schema`, `migrate_legacy_v1_to_v2` | Schema upgrade dispatcher and legacy migrations (`test_archive_migrations_legacy.py`). |
| `archive/migrations_v23.py` | `outbox_send_random_id`, `migrate_v23_phased` | Phased Schema v23 migration and deterministic outbox IDs (`test_archive_migration_and_sync.py`). |
| `archive/accounts.py` | `AccountsMixin` | Account records, auth state, deletion fencing, and lifecycle transitions (`test_telegram_account_deletion.py`, `test_telegram_account_fencing.py`). |
| `archive/accounts_origins.py` | `AccountsOriginsMixin` | Account-to-origin joins and origin state lookups (`test_archive_entities_daily.py`). |
| `archive/origins_policies.py` | `OriginsPoliciesMixin`, `default_disabled_backup_policy`, `resolve_effective_policy` | Origin discovery metadata, backup policies, and effective policy resolution (`test_archive_entities_daily.py`). |
| `archive/messages_sync.py` | `MessagesSyncMixin` | Message upserts, monotonic `event_seq` assignment, deletions, and sync queries (`test_archive_migration_and_sync.py`, `test_sync_api.py`). |
| `archive/media_queue.py` | `MediaQueueMixin` | Media download queue facade (`test_archive_leases_and_queues.py`, `test_media_cap_and_cleanup.py`). |
| `archive/media_queue_jobs.py` | `MediaQueueJobsMixin` | Media row upserts, download job enqueueing, lease-fenced claiming, heartbeats, pending paths, and completion (`test_archive_leases_and_queues.py`). |
| `archive/media_queue_claim.py` | `MediaQueueClaimMixin` | File-backed media completion (`complete_media_download_with_file`), retry/release/fail/cancel transitions, and media job/file queries (`test_archive_leases_and_queues.py`). |
| `archive/media_cleanup.py` | `MediaCleanupMixin`, `collect_package_json_media_refs` | Safe unreferenced media pruning protecting daily package refs (`test_media_cap_and_cleanup.py`). |
| `archive/compaction.py` | `StorageCompactionMixin` | Retention pruning, `raw_json` clearing, and SQLite compaction (`test_storage_compaction.py`). |
| `archive/daily_store.py` | `DailyStoreMixin` | Daily store facade composing runs, jobs, records, and outbox mixins (`test_archive_entities_daily.py`). |
| `archive/daily_runs_jobs.py` | `DailyRunsJobsMixin` | Durable daily job queue, leases, cancellation, and run lifecycle (`test_daily_jobs.py`, `test_archive_leases_and_queues.py`). |
| `archive/daily_records_outbox.py` | `DailyRecordsOutboxMixin` | Daily message points, summary content records, and delivery outbox (`test_daily.py`, `test_archive_entities_daily.py`). |
| `maintenance.py` | `raw_json_cutoff_for_retention`, `cleanup_message_raw_json`, `cleanup_daily_packages`, `cleanup_media_files`, `upgrade_and_compact_database` | Online scheduled retention cleanup routines plus offline database upgrade/compaction replacement under exclusive `flock` (`test_maintenance.py`). |
| `maintenance_systemd.py` | `install_raw_json_cleanup_timer`, `remove_raw_json_cleanup_timer` | Systemd timer unit generation for scheduled `raw_json` cleanup (`test_maintenance.py`). |
