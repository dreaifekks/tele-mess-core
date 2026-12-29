# Changelog

PyPI publishing and the current tag/version validation workflow began with
`0.3.0`. Earlier entries document source milestones; not every pre-`0.3.0`
milestone has a matching remote tag, and `v0.1.2` predates the current metadata
validation rules.

## Unreleased

## 0.3.7 - 2026-12-29

- Consolidated sync cursors onto `messages` (`event_seq`, `last_event_type`,
  `last_event_at`, `is_imported`) with `meta.last_event_seq` monotonic sequence
  tracking and phased resumable migration (Schema version 23), dropping the
  dual-write `events` table while keeping `/sync/events` latest-state
  compatible (`API_CONTRACT_VERSION = "2026-12-18.1"`).
- Gated Telegram `messages.raw_json` persistence on `capture_media_metadata`
  plus downloadable media presence (preserving NDJSON import provenance),
  stopped writing `users.raw_json`, excluded `raw_json` from daily origin-window
  reads, and extended `cleanup-raw-json` with `--clear-plain-text`,
  `--clear-user-raw`, `--prune-ok-operations-days`, and full `--dry-run`
  eligibility breakdowns.
- Added `cleanup-daily-packages` (14-day intermediate package directory
  retention with SQLite summary reconstruction and active job/outbox protection)
  and `upgrade-db` (`VACUUM INTO` integrity/FTS/fingerprint verification and
  exclusive `--replace` locking).
- Added `telegram.media_download.max_file_size_mb` 3-stage media download size
  enforcement with edit-supersede cleanup, plus `cleanup-media` disk-backed
  unreferenced media auditing, retained `package.json` reference caching, and
  SHA-256 hardlink deduplication.
- Modularized `tele_mess_core.archive` into cohesive domain modules (`base`,
  `accounts_origins`, `messages_sync`, `media_queue`, `media_cleanup`,
  `daily_store`, `compaction`) behind the `ArchiveStore` facade.
- Modularized `daily`, `telegram`, and `server` components, added offline
  `/console?preview=1` console preview mode with sanitized fixtures and query
  filters, hardened timed-out subprocess pipe reaping, and protected
  symlink-aliased media paths during concurrent `cleanup-media` sweeps.
- Added `FOCUS.md`, domain `AGENTS.md` steering docs, and `docs/` lifecycle
  tiers alongside zero-exemption privacy, attribution, and test-health ratchets
  enforced across CI and release workflows.

## 0.3.6 - 2026-11-21

- Optimized SQLite archive hot paths (Schema version 22): enabled WAL-mode
  `PRAGMA synchronous = NORMAL`, coalesced message/chat/user/cursor persistence
  in Telegram ingestion into a single write transaction, added a lock-free idle
  fast-path and index-backed selection for `claim_media_download_job`, and added
  `idx_media_files_file_path`, `idx_media_download_jobs_downloading`, and
  `idx_media_download_jobs_pending_path` indexes.
- Decoupled Telegram media downloads from live ingestion and backfill cursors
  via a persistent `media_download_jobs` queue (Schema version 21) and
  per-account async worker with lease heartbeats, crash-safe staging/publish
  cleanup, `FloodWait`-preserving backoff, `media_ready` sync events,
  `/sync/state` and `/healthz` queue metrics, and monotonic account-generation
  fencing across account deletion and recreation.
- Unified forum topic effective backup policies (`archived` > `self` > `parent`
  > `none`) across ingestion, daily packaging, MCP, and `/manage/origins`;
  stopped writing skeleton/tombstone rows on delete or reaction events for
  unarchived messages; and emitted OpenAPI 3.1 nullable schemas.
- Delivery outbox chunks are numbered and ordered per `(summary_run_id, target,
  content_kind)`, so important and point reports carry independent `[i/n]`
  prefixes and a retrying report no longer blocks the other. After 30 failed
  attempts a chunk and any trailing unsent chunks of the same report move to
  the `failed` terminal state instead of retrying forever; shutdown
  interruptions release the chunk back to `retry` without spending an attempt.
  Schema version 20 adds `delivery_outbox.content_kind` and the `failed` state,
  preserving pre-v20 `'summary'` rows without re-queueing them on rerun.
- Daily job execution now coordinates via `<data_dir>/.daily-worker.lock`:
  manual `daily-run` / `daily-summary` waits for the running core service when
  present and runs only its own job standalone when no service is running. Job
  progress, lease heartbeats, package/summary runs, cancellation cleanup,
  outbox updates, and atomic summary publication are fenced by owner attempt,
  with isolated per-attempt output directories (`attempt-<n>/`) so stale
  workers cannot overwrite published results.
- All Telegram I/O routes through `TelegramRuntimeManager`; `serve-api` and
  `smoke-telegram` run the runtime with ingestion disabled, and offline
  management calls return structured HTTP 200 error payloads promptly instead
  of timing out.
- `PATCH /manage/backup-policies` and `PATCH /manage/accounts/auth` keep
  fields the request omits instead of resetting them to defaults; patching the
  auth of an account that has no row yet still creates it.
- Full-text search treats invalid FTS syntax as literal text.
- An archive from a newer schema version is rejected before anything is
  written to it.
- Stopping the service while a daily summary runs requeues the job and leaves
  its summary run resumable instead of failing it. A job stopped while its
  package is being built still fails, and a package that is still running is
  never rebuilt by another job. A job that ends canceled while stopping drops
  its unsent delivery chunks and closes its summary run instead of sending them
  on the next start.
- Daily delivery accepts Telegram accounts that were added through the
  management API and exist only in SQLite.
- Media responses send RFC 5987 filenames and only header-safe MIME types.
- Codex batches run in a read-only sandbox from `storage.data_dir/ai-work`
  unless `daily.ai.work_dir` is set.
- Opening an archive that is already at the current schema version no longer
  runs DDL or recreates the full-text triggers, so messages written by a
  concurrent process are always indexed. `schema.sql` is now the complete
  current schema, and the full-text index is checked and rebuilt only during
  upgrades. An upgrade that fails after its migrations is finished on the next
  open instead of leaving the full-text index unrepaired, and messages written
  by another process while an upgrade replaces the full-text triggers are
  indexed. A current archive missing a table, index, or trigger of the schema,
  such as one left by an interrupted open of an earlier release, is repaired
  on open, and one missing its `database_id` gets one.
- Telegram accounts are resolved in one place for the runtime, the management
  API, and daily delivery. The runtime no longer starts a Telegram client for a
  management account of another source, and enabling delivery to an account
  managed in SQLite now fails at configuration time when no configured account
  can lend it API credentials. A delivery account removed later only fails the
  delivery; daily jobs are still queued and analyzed. Auth, discovery, and
  participant refresh requests for a source other than `telegram` are rejected
  instead of reaching the Telegram account with the same ID.
- Importing the HTTP API, MCP endpoint, daily worker, or CLI no longer loads
  Telethon; only the Telegram runtime and services do. The services stay
  importable from `tele_mess_core.telegram` and load on first access. A missing Telethon in
  origin discovery now raises instead of being reported as a partial topic
  discovery result.
- HTTP GET endpoints read query parameters and their defaults from the API
  contract, so the documented defaults are the ones applied. List endpoints for
  daily package runs, summary runs, summary jobs, and summary records now
  default to `limit=500` instead of 100, and `/sync/messages?latest=true`
  without a limit returns up to 100 messages instead of 50.
- The unused `timezone` key of `telegram.accounts` entries was removed; daily
  packages take their timezone from the request or the daily schedule. An old
  config that still sets it keeps loading.
- Daily reports recognize images the same way the archive and the API do, so
  photos saved without a file extension and images sent as files are passed to
  image analysis and to the summary provider.
- Daily packages no longer write the unused `normal-groups/` files; the
  groups stay in `package.json`.
- Management writes for accounts, origins, backup policies, and participants
  return the row they wrote by primary key instead of scanning the whole list.
  Marking an archived origin important no longer fails with 400, and a source
  other than `telegram` no longer gets the Telegram row with the same IDs back.

## 0.3.5 - 2026-10-13

- Added a read-only MCP endpoint at `POST /mcp` (stateless Streamable HTTP,
  no new dependencies) with seven tools for AI agents: `overview`,
  `list_sources`, `search_messages`, `read_messages`, `list_daily_reports`,
  `read_daily_report`, and `search_points`. Message search matches keywords
  as substrings so Chinese text is searchable, with an opt-in whole-word mode
  backed by the full-text index.
- Added the optional `server.mcp_token`, which is accepted only by `/mcp` so
  agents never hold the management token.
- Changed the `q` filter of `GET /manage/daily-summary-records` and
  `GET /manage/daily-message-points` to match `%` and `_` literally instead of
  treating them as wildcards.
- Keep each Telegram account reconnect loop alive when persisting its failure
  state also fails, such as while the host filesystem is full.
- Record explicit Telegram runtime timeout errors in the delivery outbox and
  let service shutdown cancel an in-flight bridge call promptly.

## 0.3.4 - 2026-08-08

- Added server-side filename, normalized media-type, and exact extension filters
  to `GET /sync/media-files`; filters compose with existing criteria and run
  before ordering and limiting results.
- Added derived `filename`, `file_extension`, and `media_type` fields to shared
  media responses so macOS and other clients can consume one authoritative
  classification contract.

## 0.3.3 - 2026-08-08

- Changed Telegram sticker backup to archive the associated emoji text by
  default, and added an opt-in per-origin `download_stickers` policy for also
  saving the original sticker or custom-emoji document file.
- Made startup repair a missing `download_stickers` column even when the
  database already reports schema version 19.

## 0.3.2 - 2026-08-07

- Isolated direct Codex daily-analysis batches with `--disable hooks` and
  `--ephemeral` so lifecycle hooks do not retain batch prompts and Codex does
  not create session rollout files for them.
- Keep Telegram Markdown entities intact across summary message boundaries so
  later delivery chunks retain bold text, links, and fenced code formatting.
- Reworked the public project overview and package metadata, added a public
  roadmap and open-source governance files, and added continuous verification
  for pull requests and `master` across Python 3.11 through 3.14.
- Expanded ignored local-data patterns to reduce the risk of committing
  workspaces, archives, media, logs, sessions, or environment files.

## 0.3.1 - 2026-07-24

- Changed the systemd daily timer to enqueue durable jobs for the running core
  worker instead of opening a second Telegram client against the same Telethon
  SQLite session.
- Made the durable daily worker recover with backoff after SQLite lock or loop
  errors instead of silently losing its background thread.
- Batched raw JSON retention cleanup commits to avoid one long archive write
  transaction blocking ingestion and daily job claims.

## 0.3.0 - 2026-07-19

- Added a macOS-oriented `run-local` mode that runs Telegram ingestion and the
  durable daily worker without starting HTTP unless `--web` is supplied.
- Added stable workspace/config discovery plus a non-mutating `paths` command;
  macOS local mode defaults to `~/Library/Application Support/tele-mess-core`.
- Added restart-safe Telegram recovery with Telethon update catch-up, separate
  live/history cursors, fixed-head paginated backfill, and durable retry state so
  a newly received message cannot skip content sent while the Mac was offline.
- Existing capture cursors perform one conservative, paginated full-history
  reconciliation during the v18 schema upgrade so gaps created by the legacy
  shared cursor are repaired instead of being treated as complete.
- Added a tag-driven PyPI Trusted Publishing workflow and documented one-command
  `uvx tele-mess-core run-local` startup for the macOS client integration.
- Fixed Telegram error construction on the declared minimum Python 3.11 runtime.
- Normalized workspace-relative managed session paths and added a configurable
  `daily.ai.work_dir` for external AI subprocesses.
- Render daily Telegram summary deliveries with Markdown instead of sending the
  generated Markdown source as plain text; standard headings are adapted to
  Telegram-compatible bold headings while hashtags such as `#point` remain searchable.
- Added a Codex usage-limit circuit breaker that switches the remainder of a
  summary run to a configurable OpenAI-compatible Responses fallback without
  storing its API key in tracked configuration.
- Added durable delayed retry state for transient fallback failures, including
  one configurable 20-minute retry that survives worker restarts and remains
  cancelable.
- Sanitized provider errors before storing them, and downgrade image stages to
  explicit no-vision artifacts when the fallback model cannot accept images.
- Split daily AI output into an important-origin full-context report and a
  separate `#point` digest built from structured message points extracted from
  all eligible origins.
- Added queryable message-point fields for time, tags, content, Telegram source,
  importance, and evidence, plus a filtered Message Points view in the built-in
  console.
- Added typed daily summary records so important daily reports, point digests,
  and legacy per-origin/group artifacts can be distinguished.
- Hid failed/canceled-run points from normal queries while keeping an explicit
  diagnostic view, and discard unsent Telegram chunks when a job is canceled.
- Paginated origin-window reads so high-volume days are not silently truncated
  at 10,000 messages.
- Changed the default Codex CLI model template to `gpt-5.6-sol` with `{model}`
  and task-specific `{output_schema}` placeholders.
- Added SQLite-backed `GET`/`PATCH /manage/daily-summary-delivery` configuration for clients.
- Allowed schedule updates to persist a nested `delivery` target and reject unknown fields instead of returning a false success.
- Changed scheduled and background summary jobs to resolve the persisted delivery target before creating the Telegram outbox.

## 0.2.5 - 2026-07-09

- Added configurable Telegram delivery for final daily summaries, targeting a chosen account, group/channel, and optional forum topic.
- Added Telegram-searchable hashtag/date/provider headers before delivered summary Markdown.
- Documented discovery-based group/channel/topic selection for summary delivery.

## 0.2.4 - 2026-07-04

- Fixed daily package media enrichment for large message batches by splitting media lookups before SQLite expression-depth limits are reached.
- Updated daily summary prompts to produce topic/event based reports instead of flat message lists.
- Added Telegram `tg://` deeplinks to daily package message records and instructed summaries to prefer them for topic start links.

## 0.2.3 - 2026-07-04

- Added daily package/summary progress counters and soft-deletable summary records with batch management APIs.
- Added background daily summary jobs that run package plus summary end to end and support cancellation of active provider processes.

## 0.2.2 - 2026-07-04

- Changed the daily systemd job to run package generation and Codex-backed summary generation together.
- Added tag-set based daily summary grouping with stored `tags_csv` metadata and multiple summary records per run.
- Updated parent/topic tag handling so topics inherit parent grouping unless they have distinct tags or are important.
- Skipped origins with no messages in the daily window before grouping and summary generation.
- Expanded daily summary prompts to preserve full normal-origin content up to 200 messages, handle important origins at full length, and add an `info` tag instruction focused on information collection.

## 0.2.1 - 2026-07-03

- Added raw Telegram JSON retention cleanup for message rows.
- Added a weekly systemd user timer installer for raw JSON cleanup.
- Added WAL checkpoint support after cleanup and documented optional VACUUM usage.

## 0.2.0 - 2026-07-03

- Added daily origin packaging by group, tag, tag intersections, timezone, and daily window.
- Added important-origin handling with staged AI analysis tasks, including media OCR/image analysis placeholders and Codex CLI provider support.
- Added persistent daily summary/package storage plus list, detail, filter, create, and rerun APIs.
- Added systemd user timer installation and schedule update commands for daily package jobs.
- Documented the durable daily packaging and AI analysis behavior in `docs/daily-packaging.md`.

## 0.1.2 - 2026-07-03

- Kept sticker and custom-emoji documents as archive metadata without trying to
  download them as regular media files.

## 0.1.1 - 2026-07-03

- Added a generated API contract registry for sync, management, docs, and console endpoints.
- Added runtime API documentation endpoints: `/manage/api-manifest`, `/openapi.json`, and `/docs/api.md`.
- Added `tele-mess-core generate-api-docs` and `--check` for static API documentation.
- Added generated `docs/api.md`, `docs/openapi.json`, and `docs/api-agent.md`.
- Added `AGENT.md` and `AGENTS.md` for agent-facing repository guidance.
- Updated the built-in console to read and display the API contract hash.
