from __future__ import annotations

import hashlib
import sqlite3
from typing import Callable


Migration = Callable[[sqlite3.Connection], None]

LAST_EVENT_SEQ_META = "last_event_seq"
V23_EVENTS_HWM_META = "v23_events_hwm"
UPGRADE_PENDING_META = "upgrade_pending"
V23_DEFAULT_BATCH_SIZE = 5_000


def outbox_send_random_id(outbox_id: str) -> int:
    """Derive a deterministic non-zero signed 64-bit random_id for Telegram SendMessageRequest."""
    digest = hashlib.sha256(f"tele-mess-core:outbox:{outbox_id}".encode("utf-8")).digest()
    value = int.from_bytes(digest[:8], "big", signed=True)
    return value if value != 0 else 1


def apply_migrations(connection: sqlite3.Connection, current_version: int, target_version: int) -> None:
    if current_version > target_version:
        raise RuntimeError(
            f"Database schema version {current_version} is newer than supported version {target_version}"
        )
    for version in range(current_version + 1, target_version + 1):
        migration = MIGRATIONS.get(version)
        if migration is None:
            raise RuntimeError(f"Missing database migration for version {version}")
        connection.execute("BEGIN IMMEDIATE")
        try:
            migration(connection)
            connection.execute(f"PRAGMA user_version = {version}")
            connection.execute(
                "INSERT INTO meta(key, value) VALUES('schema_version', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (str(version),),
            )
            connection.commit()
        except Exception:
            connection.rollback()
            raise


def _migration_13(connection: sqlite3.Connection) -> None:
    _ensure_column(connection, "daily_summary_jobs", "request_json", "TEXT")
    _ensure_column(connection, "daily_summary_jobs", "dedupe_key", "TEXT")
    _ensure_column(connection, "daily_summary_jobs", "worker_id", "TEXT")
    _ensure_column(connection, "daily_summary_jobs", "lease_until", "TEXT")
    _ensure_column(connection, "daily_summary_jobs", "heartbeat_at", "TEXT")
    _ensure_column(connection, "daily_summary_jobs", "attempt", "INTEGER NOT NULL DEFAULT 0")
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS delivery_outbox (
          outbox_id TEXT PRIMARY KEY,
          summary_run_id TEXT NOT NULL,
          job_id TEXT,
          account_id TEXT NOT NULL,
          origin_id INTEGER NOT NULL,
          topic_id INTEGER NOT NULL DEFAULT 0,
          chunk_index INTEGER NOT NULL,
          chunk_count INTEGER NOT NULL,
          content TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'pending',
          attempts INTEGER NOT NULL DEFAULT 0,
          message_id INTEGER,
          last_error TEXT,
          next_attempt_at TEXT,
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL,
          sent_at TEXT,
          UNIQUE(summary_run_id, account_id, origin_id, topic_id, chunk_index)
        )
        """
    )
    connection.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_daily_summary_jobs_active_dedupe
        ON daily_summary_jobs(dedupe_key)
        WHERE dedupe_key IS NOT NULL
          AND status IN ('queued', 'running', 'cancel_requested')
        """
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_daily_summary_jobs_claim ON daily_summary_jobs(status, lease_until, started_at)"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_delivery_outbox_pending ON delivery_outbox(status, next_attempt_at, created_at)"
    )


def _migration_14(connection: sqlite3.Connection) -> None:
    statements = (
        """
        CREATE TRIGGER IF NOT EXISTS daily_summary_jobs_validate_insert
        BEFORE INSERT ON daily_summary_jobs
        WHEN NEW.status NOT IN ('queued', 'running', 'cancel_requested', 'completed', 'failed', 'canceled')
          OR NEW.progress_total < 0
          OR NEW.progress_current < 0
          OR (NEW.progress_total > 0 AND NEW.progress_current > NEW.progress_total)
          OR NEW.attempt < 0
        BEGIN
          SELECT RAISE(ABORT, 'invalid daily summary job state');
        END
        """,
        """
        CREATE TRIGGER IF NOT EXISTS daily_summary_jobs_validate_update
        BEFORE UPDATE ON daily_summary_jobs
        WHEN NEW.status NOT IN ('queued', 'running', 'cancel_requested', 'completed', 'failed', 'canceled')
          OR NEW.progress_total < 0
          OR NEW.progress_current < 0
          OR (NEW.progress_total > 0 AND NEW.progress_current > NEW.progress_total)
          OR NEW.attempt < 0
        BEGIN
          SELECT RAISE(ABORT, 'invalid daily summary job state');
        END
        """,
        """
        CREATE TRIGGER IF NOT EXISTS delivery_outbox_validate_insert
        BEFORE INSERT ON delivery_outbox
        WHEN NEW.status NOT IN ('pending', 'sending', 'retry', 'sent')
          OR NEW.chunk_index <= 0
          OR NEW.chunk_count <= 0
          OR NEW.chunk_index > NEW.chunk_count
          OR NEW.attempts < 0
        BEGIN
          SELECT RAISE(ABORT, 'invalid delivery outbox state');
        END
        """,
        """
        CREATE TRIGGER IF NOT EXISTS delivery_outbox_validate_update
        BEFORE UPDATE ON delivery_outbox
        WHEN NEW.status NOT IN ('pending', 'sending', 'retry', 'sent')
          OR NEW.chunk_index <= 0
          OR NEW.chunk_count <= 0
          OR NEW.chunk_index > NEW.chunk_count
          OR NEW.attempts < 0
        BEGIN
          SELECT RAISE(ABORT, 'invalid delivery outbox state');
        END
        """,
    )
    for statement in statements:
        connection.execute(statement)


def _migration_15(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS daily_summary_delivery (
          id INTEGER PRIMARY KEY CHECK (id = 1),
          enabled INTEGER NOT NULL DEFAULT 0 CHECK (enabled IN (0, 1)),
          account_id TEXT,
          origin_id INTEGER,
          topic_id INTEGER NOT NULL DEFAULT 0,
          updated_at TEXT NOT NULL,
          CHECK (enabled = 0 OR (account_id IS NOT NULL AND account_id != '' AND origin_id IS NOT NULL))
        )
        """
    )


def _migration_16(connection: sqlite3.Connection) -> None:
    _ensure_column(connection, "daily_summary_records", "record_type", "TEXT NOT NULL DEFAULT 'summary'")
    connection.execute(
        """
        UPDATE daily_summary_records
        SET record_type = CASE
          WHEN content_json IS NOT NULL
           AND content_json != ''
           AND json_valid(content_json)
          THEN COALESCE(CAST(json_extract(content_json, '$.record_type') AS TEXT), 'summary')
          ELSE 'summary'
        END
        WHERE record_type = 'summary'
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS daily_message_points (
          point_id TEXT PRIMARY KEY,
          run_id TEXT NOT NULL,
          package_run_id TEXT NOT NULL,
          date TEXT NOT NULL,
          timezone TEXT NOT NULL,
          source TEXT NOT NULL DEFAULT 'telegram',
          account_id TEXT NOT NULL,
          origin_id INTEGER NOT NULL,
          topic_id INTEGER NOT NULL DEFAULT 0,
          origin_title TEXT,
          message_id INTEGER,
          occurred_at TEXT NOT NULL,
          tags_json TEXT NOT NULL DEFAULT '[]',
          tags_csv TEXT,
          content TEXT NOT NULL CHECK (length(trim(content)) > 0),
          telegram_deeplink TEXT,
          permalink TEXT,
          importance_score INTEGER NOT NULL DEFAULT 3 CHECK (importance_score BETWEEN 1 AND 5),
          importance_reason TEXT,
          origin_important INTEGER NOT NULL DEFAULT 0 CHECK (origin_important IN (0, 1)),
          source_refs_json TEXT NOT NULL DEFAULT '[]',
          provider TEXT,
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL
        )
        """
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_daily_summary_records_type_date "
        "ON daily_summary_records(record_type, date, created_at)"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_daily_message_points_run "
        "ON daily_message_points(run_id, occurred_at, point_id)"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_daily_message_points_lookup "
        "ON daily_message_points(date, source, account_id, origin_id, topic_id, occurred_at)"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_daily_message_points_importance "
        "ON daily_message_points(date, importance_score, occurred_at)"
    )


def _migration_17(connection: sqlite3.Connection) -> None:
    _ensure_column(connection, "daily_summary_jobs", "retry_at", "TEXT")
    _ensure_column(connection, "daily_summary_jobs", "retry_count", "INTEGER NOT NULL DEFAULT 0")
    for table in ("daily_summary_jobs", "daily_summary_runs"):
        columns = {str(row[1]) for row in connection.execute(f"PRAGMA table_info({table})").fetchall()}
        if not {"error", "progress_json"}.issubset(columns):
            continue
        connection.execute(
            f"""
            UPDATE {table}
            SET error = 'Codex usage limit reached',
                progress_json = CASE
                  WHEN progress_json IS NOT NULL AND json_valid(progress_json)
                  THEN json_set(
                    progress_json,
                    '$.error', 'Codex usage limit reached',
                    '$.error_kind', 'codex_usage_limit',
                    '$.retryable', 1
                  )
                  ELSE progress_json
                END
            WHERE error LIKE '%chatgpt.com/codex/settings/usage%'
               OR error LIKE '%You''ve hit your usage limit%'
            """
        )
    connection.execute("DROP INDEX IF EXISTS idx_daily_summary_jobs_claim")
    connection.execute(
        "CREATE INDEX idx_daily_summary_jobs_claim "
        "ON daily_summary_jobs(status, retry_at, lease_until, started_at)"
    )


def _migration_18(connection: sqlite3.Connection) -> None:
    table = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'capture_cursors'"
    ).fetchone()
    if table is None:
        return
    _ensure_column(
        connection,
        "capture_cursors",
        "history_scanned_through_id",
        "INTEGER NOT NULL DEFAULT 0",
    )
    _ensure_column(
        connection,
        "capture_cursors",
        "observed_max_message_id",
        "INTEGER NOT NULL DEFAULT 0",
    )
    _ensure_column(connection, "capture_cursors", "backfill_head_message_id", "INTEGER")
    _ensure_column(connection, "capture_cursors", "backfill_status", "TEXT")
    _ensure_column(connection, "capture_cursors", "backfill_error", "TEXT")
    _ensure_column(connection, "capture_cursors", "backfill_count", "INTEGER")
    connection.execute(
        """
        UPDATE capture_cursors
        SET history_scanned_through_id = 0,
            observed_max_message_id = MAX(
              COALESCE(observed_max_message_id, 0),
              COALESCE(last_message_id, 0)
            ),
            last_message_id = MAX(
              COALESCE(last_message_id, 0),
              COALESCE(observed_max_message_id, 0)
            ),
            backfill_status = CASE
              WHEN COALESCE(last_message_id, 0) > 0 THEN 'migration_rescan'
              ELSE backfill_status
            END
        """
    )


def _migration_19(connection: sqlite3.Connection) -> None:
    table = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'backup_policies'"
    ).fetchone()
    if table is None:
        return
    _ensure_column(
        connection,
        "backup_policies",
        "download_stickers",
        "INTEGER NOT NULL DEFAULT 0",
    )


def _migration_20(connection: sqlite3.Connection) -> None:
    table = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'delivery_outbox'"
    ).fetchone()
    if table is None:
        return
    columns = {str(row[1]) for row in connection.execute("PRAGMA table_info(delivery_outbox)").fetchall()}
    had_claim_token = "claim_token" in columns
    if "content_kind" not in columns:
        connection.execute(
            """
            CREATE TABLE delivery_outbox_v20 (
              outbox_id TEXT PRIMARY KEY,
              summary_run_id TEXT NOT NULL,
              job_id TEXT,
              account_id TEXT NOT NULL,
              origin_id INTEGER NOT NULL,
              topic_id INTEGER NOT NULL DEFAULT 0,
              content_kind TEXT NOT NULL DEFAULT 'summary',
              chunk_index INTEGER NOT NULL,
              chunk_count INTEGER NOT NULL,
              content TEXT NOT NULL,
              status TEXT NOT NULL DEFAULT 'pending',
              attempts INTEGER NOT NULL DEFAULT 0,
              claim_token INTEGER NOT NULL DEFAULT 0,
              send_random_id INTEGER,
              message_id INTEGER,
              last_error TEXT,
              next_attempt_at TEXT,
              created_at TEXT NOT NULL,
              updated_at TEXT NOT NULL,
              sent_at TEXT,
              UNIQUE(summary_run_id, account_id, origin_id, topic_id, content_kind, chunk_index)
            )
            """
        )
        connection.execute(
            """
            INSERT INTO delivery_outbox_v20(
              outbox_id, summary_run_id, job_id, account_id, origin_id, topic_id,
              content_kind, chunk_index, chunk_count, content, status, attempts,
              claim_token, send_random_id, message_id, last_error, next_attempt_at,
              created_at, updated_at, sent_at
            )
            SELECT
              outbox_id, summary_run_id, job_id, account_id, origin_id, topic_id,
              'summary', chunk_index, chunk_count, content,
              CASE
                WHEN status = 'sending' OR (status = 'retry' AND attempts > 0) THEN 'failed'
                ELSE status
              END,
              attempts,
              attempts,
              NULL,
              message_id,
              CASE
                WHEN status = 'sending' THEN COALESCE(last_error, 'migrated_in_flight_sending_uncertain')
                WHEN status = 'retry' AND attempts > 0 THEN COALESCE(last_error, 'migrated_attempted_delivery_uncertain')
                ELSE last_error
              END,
              CASE
                WHEN status = 'sending' OR (status = 'retry' AND attempts > 0) THEN NULL
                ELSE next_attempt_at
              END,
              created_at, updated_at, sent_at
            FROM delivery_outbox
            """
        )
        connection.execute("DROP TABLE delivery_outbox")
        connection.execute("ALTER TABLE delivery_outbox_v20 RENAME TO delivery_outbox")
        _fail_trailing_outbox_after_failed(connection)
    else:
        _ensure_column(connection, "delivery_outbox", "claim_token", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(connection, "delivery_outbox", "send_random_id", "INTEGER")
        if not had_claim_token:
            connection.execute("UPDATE delivery_outbox SET claim_token = attempts WHERE claim_token < attempts")
        isolated = connection.execute(
            """
            UPDATE delivery_outbox
            SET status = 'failed',
                last_error = CASE
                  WHEN status = 'sending' THEN COALESCE(last_error, 'migrated_in_flight_sending_uncertain')
                  ELSE COALESCE(last_error, 'migrated_attempted_delivery_uncertain')
                END,
                next_attempt_at = NULL
            WHERE send_random_id IS NULL
              AND (status = 'sending' OR (status = 'retry' AND attempts > 0))
            """
        )
        if isolated.rowcount > 0:
            _fail_trailing_outbox_after_failed(connection)

    missing_random = connection.execute(
        "SELECT outbox_id FROM delivery_outbox WHERE send_random_id IS NULL"
    ).fetchall()
    for row in missing_random:
        outbox_id = str(row[0])
        connection.execute(
            "UPDATE delivery_outbox SET send_random_id = ? WHERE outbox_id = ?",
            (outbox_send_random_id(outbox_id), outbox_id),
        )

    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_delivery_outbox_pending ON delivery_outbox(status, next_attempt_at, created_at)"
    )
    connection.execute("DROP TRIGGER IF EXISTS delivery_outbox_validate_insert")
    connection.execute("DROP TRIGGER IF EXISTS delivery_outbox_validate_update")
    connection.execute(
        """
        CREATE TRIGGER delivery_outbox_validate_insert
        BEFORE INSERT ON delivery_outbox
        WHEN NEW.status NOT IN ('pending', 'sending', 'retry', 'sent', 'failed')
          OR length(trim(COALESCE(NEW.content_kind, ''))) = 0
          OR NEW.chunk_index <= 0
          OR NEW.chunk_count <= 0
          OR NEW.chunk_index > NEW.chunk_count
          OR NEW.attempts < 0
          OR NEW.claim_token < 0
        BEGIN
          SELECT RAISE(ABORT, 'invalid delivery outbox state');
        END
        """
    )
    connection.execute(
        """
        CREATE TRIGGER delivery_outbox_validate_update
        BEFORE UPDATE ON delivery_outbox
        WHEN NEW.status NOT IN ('pending', 'sending', 'retry', 'sent', 'failed')
          OR length(trim(COALESCE(NEW.content_kind, ''))) = 0
          OR NEW.chunk_index <= 0
          OR NEW.chunk_count <= 0
          OR NEW.chunk_index > NEW.chunk_count
          OR NEW.attempts < 0
          OR NEW.claim_token < 0
        BEGIN
          SELECT RAISE(ABORT, 'invalid delivery outbox state');
        END
        """
    )


def _fail_trailing_outbox_after_failed(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        UPDATE delivery_outbox
        SET status = 'failed',
            last_error = COALESCE(last_error, 'blocked by migrated_in_flight_sending_uncertain'),
            next_attempt_at = NULL
        WHERE status IN ('pending', 'retry')
          AND EXISTS (
            SELECT 1 FROM delivery_outbox earlier
            WHERE earlier.summary_run_id = delivery_outbox.summary_run_id
              AND earlier.account_id = delivery_outbox.account_id
              AND earlier.origin_id = delivery_outbox.origin_id
              AND earlier.topic_id = delivery_outbox.topic_id
              AND earlier.content_kind = delivery_outbox.content_kind
              AND earlier.chunk_index < delivery_outbox.chunk_index
              AND earlier.status = 'failed'
          )
        """
    )


def _migration_21(connection: sqlite3.Connection) -> None:
    """Create the persistent media_download_jobs table, indexes, and validation triggers."""
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS media_download_jobs (
          job_id TEXT PRIMARY KEY,
          source TEXT NOT NULL DEFAULT 'telegram',
          account_id TEXT NOT NULL,
          chat_id INTEGER NOT NULL,
          message_id INTEGER NOT NULL,
          topic_id INTEGER NOT NULL DEFAULT 0,
          media_kind TEXT,
          is_sticker_like INTEGER NOT NULL DEFAULT 0,
          replace_existing INTEGER NOT NULL DEFAULT 0,
          target_edited_at TEXT,
          pending_file_path TEXT,
          status TEXT NOT NULL DEFAULT 'pending',
          attempts INTEGER NOT NULL DEFAULT 0,
          max_attempts INTEGER NOT NULL DEFAULT 8,
          claim_token INTEGER NOT NULL DEFAULT 0,
          next_attempt_at TEXT,
          last_error TEXT,
          error_code TEXT,
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL,
          completed_at TEXT,
          UNIQUE(source, account_id, chat_id, message_id)
        )
        """
    )
    _ensure_column(connection, "media_download_jobs", "replace_existing", "INTEGER NOT NULL DEFAULT 0")
    _ensure_column(connection, "media_download_jobs", "target_edited_at", "TEXT")
    _ensure_column(connection, "media_download_jobs", "pending_file_path", "TEXT")
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_media_download_jobs_claim
          ON media_download_jobs(source, account_id, status, next_attempt_at, created_at)
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_media_download_jobs_status
          ON media_download_jobs(status)
        """
    )
    connection.execute("DROP TRIGGER IF EXISTS media_download_jobs_validate_insert")
    connection.execute("DROP TRIGGER IF EXISTS media_download_jobs_validate_update")
    connection.execute(
        """
        CREATE TRIGGER media_download_jobs_validate_insert
        BEFORE INSERT ON media_download_jobs
        WHEN NEW.status NOT IN ('pending', 'downloading', 'retry', 'completed', 'failed', 'canceled')
          OR NEW.attempts < 0
          OR NEW.max_attempts <= 0
          OR NEW.claim_token < 0
          OR NEW.is_sticker_like NOT IN (0, 1)
          OR NEW.replace_existing NOT IN (0, 1)
        BEGIN
          SELECT RAISE(ABORT, 'invalid media download job state');
        END
        """
    )
    connection.execute(
        """
        CREATE TRIGGER media_download_jobs_validate_update
        BEFORE UPDATE ON media_download_jobs
        WHEN NEW.status NOT IN ('pending', 'downloading', 'retry', 'completed', 'failed', 'canceled')
          OR NEW.attempts < 0
          OR NEW.max_attempts <= 0
          OR NEW.claim_token < 0
          OR NEW.is_sticker_like NOT IN (0, 1)
          OR NEW.replace_existing NOT IN (0, 1)
        BEGIN
          SELECT RAISE(ABORT, 'invalid media download job state');
        END
        """
    )


def _migration_22(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_media_files_file_path
          ON media_files(file_path)
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_media_download_jobs_downloading
          ON media_download_jobs(source, account_id, updated_at)
          WHERE status = 'downloading'
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_media_download_jobs_pending_path
          ON media_download_jobs(pending_file_path)
          WHERE pending_file_path IS NOT NULL
        """
    )


def migrate_v23_phased(
    connection: sqlite3.Connection,
    *,
    commit_batches: bool = False,
    batch_size: int = V23_DEFAULT_BATCH_SIZE,
    raw_json_cutoff_sent_at: str | None = None,
    clear_plain_text_raw_json: bool = False,
    checkpoint_every_batches: int = 4,
) -> dict[str, int]:
    """Backfill messages(event_seq, last_event_type, last_event_at, is_imported) from events in bounded rowid batches, then drop events."""
    if batch_size < 1:
        raise ValueError("batch_size must be at least 1")

    def begin_if_needed() -> None:
        if commit_batches and not connection.in_transaction:
            connection.execute("BEGIN IMMEDIATE")

    def commit_if_needed() -> None:
        if commit_batches and connection.in_transaction:
            connection.commit()

    def checkpoint_if_needed(batch_counter: int, *, force: bool = False) -> None:
        if not commit_batches:
            return
        if force or (checkpoint_every_batches > 0 and batch_counter % checkpoint_every_batches == 0):
            if connection.in_transaction:
                connection.commit()
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    orig_secure_delete = int(connection.execute("PRAGMA secure_delete").fetchone()[0])
    secure_delete_token = {0: "OFF", 1: "ON", 2: "FAST"}.get(orig_secure_delete, "ON")
    changed_secure_delete = False
    if commit_batches and orig_secure_delete != 0:
        if connection.in_transaction:
            connection.commit()
        connection.execute("PRAGMA secure_delete = OFF")
        changed_secure_delete = True

    try:
        begin_if_needed()
        connection.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        if commit_batches:
            # Stamp schema_version=23 alongside upgrade_pending=1 before committing any phased v23 batch so
            # an older v22 service fails fast instead of reopening and writing stale events mid-migration.
            _set_meta(connection, UPGRADE_PENDING_META, "1")
            _set_meta(connection, "schema_version", "23")
            connection.execute("PRAGMA user_version = 23")
        has_messages = _table_exists(connection, "messages")
        has_events = _table_exists(connection, "events")
        has_users = _table_exists(connection, "users")

        if has_messages:
            _ensure_column(connection, "messages", "event_seq", "INTEGER NOT NULL DEFAULT 0")
            _ensure_column(connection, "messages", "last_event_type", "TEXT NOT NULL DEFAULT 'new'")
            _ensure_column(connection, "messages", "last_event_at", "TEXT")
            _ensure_column(connection, "messages", "is_imported", "INTEGER NOT NULL DEFAULT 0")
            connection.execute("DROP INDEX IF EXISTS idx_messages_deleted")
        if has_events:
            connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_events_chat_msg "
                "ON events(source, account_id, chat_id, message_id)"
            )
        commit_if_needed()

        begin_if_needed()
        meta_last_seq = _get_int_meta(connection, LAST_EVENT_SEQ_META)
        meta_v23_hwm = _get_int_meta(connection, V23_EVENTS_HWM_META)
        max_msg_seq = (
            int(connection.execute("SELECT COALESCE(MAX(event_seq), 0) FROM messages").fetchone()[0])
            if has_messages
            else 0
        )
        max_events_seq = (
            int(connection.execute("SELECT COALESCE(MAX(seq), 0) FROM events").fetchone()[0])
            if has_events
            else 0
        )
        sqlite_seq_events = 0
        if has_events and _table_exists(connection, "sqlite_sequence"):
            seq_row = connection.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM sqlite_sequence WHERE name = 'events'"
            ).fetchone()
            sqlite_seq_events = int(seq_row[0]) if seq_row is not None else 0

        hwm = max(meta_last_seq, meta_v23_hwm, max_msg_seq, max_events_seq, sqlite_seq_events)
        _set_meta(connection, V23_EVENTS_HWM_META, str(hwm))
        _set_meta(connection, LAST_EVENT_SEQ_META, str(hwm))
        commit_if_needed()

        backfilled_batches = 0
        orphan_assigned = 0
        clear_plain_flag = 1 if clear_plain_text_raw_json else 0
        want_raw_cleanup = clear_plain_text_raw_json or (raw_json_cutoff_sent_at is not None)

        if has_messages and (has_events or want_raw_cleanup):
            last_rowid = 0
            while True:
                rows = connection.execute(
                    "SELECT rowid FROM messages WHERE rowid > ? ORDER BY rowid ASC LIMIT ?",
                    (last_rowid, batch_size),
                ).fetchall()
                if not rows:
                    break
                first_rowid = int(rows[0][0])
                last_rowid = int(rows[-1][0])
                begin_if_needed()
                if has_events:
                    # 1) Backfill event_seq / last_event_type / last_event_at for unmigrated rows in this chunk.
                    connection.execute(
                        """
                        UPDATE messages
                        SET (event_seq, last_event_type, last_event_at) = (
                          SELECT seq, event_type, CASE WHEN event_at = messages.ingested_at THEN NULL ELSE event_at END
                          FROM (
                            SELECT seq, event_type, event_at FROM (
                              SELECT e.seq AS seq, e.event_type AS event_type, e.event_at AS event_at
                              FROM events e
                              WHERE e.source = messages.source
                                AND e.account_id = messages.account_id
                                AND e.chat_id = messages.chat_id
                                AND e.message_id = messages.message_id
                              ORDER BY e.seq DESC
                              LIMIT 1
                            )
                            UNION ALL
                            SELECT messages.event_seq, messages.last_event_type, COALESCE(messages.last_event_at, messages.ingested_at)
                            LIMIT 1
                          )
                        )
                        WHERE rowid BETWEEN ? AND ?
                          AND (
                            event_seq <= 0
                            OR EXISTS (
                              SELECT 1
                              FROM events e_newer
                              WHERE e_newer.source = messages.source
                                AND e_newer.account_id = messages.account_id
                                AND e_newer.chat_id = messages.chat_id
                                AND e_newer.message_id = messages.message_id
                                AND e_newer.seq > messages.event_seq
                            )
                          )
                        """,
                        (first_rowid, last_rowid),
                    )
                    # 2) Stamp permanent import provenance across ALL rows in this chunk before events is dropped
                    #    so reactions/deletes after an import never lose import provenance.
                    connection.execute(
                        """
                        UPDATE messages
                        SET is_imported = 1
                        WHERE rowid BETWEEN ? AND ?
                          AND is_imported = 0
                          AND (
                            last_event_type = 'import'
                            OR EXISTS (
                              SELECT 1
                              FROM events e2
                              WHERE e2.source = messages.source
                                AND e2.account_id = messages.account_id
                                AND e2.chat_id = messages.chat_id
                                AND e2.message_id = messages.message_id
                                AND e2.event_type = 'import'
                            )
                          )
                        """,
                        (first_rowid, last_rowid),
                    )
                    if want_raw_cleanup:
                        connection.execute(
                            """
                            UPDATE messages
                            SET raw_json = NULL
                            WHERE rowid BETWEEN ? AND ?
                              AND raw_json IS NOT NULL
                              AND (
                                (? = 1 AND has_media = 0 AND source = 'telegram' AND is_imported = 0 AND last_event_type != 'import')
                                OR (? IS NOT NULL AND sent_at < ?)
                              )
                            """,
                            (
                                first_rowid,
                                last_rowid,
                                clear_plain_flag,
                                raw_json_cutoff_sent_at,
                                raw_json_cutoff_sent_at,
                            ),
                        )
                elif want_raw_cleanup:
                    connection.execute(
                        """
                        UPDATE messages
                        SET is_imported = 1
                        WHERE rowid BETWEEN ? AND ?
                          AND is_imported = 0
                          AND last_event_type = 'import'
                        """,
                        (first_rowid, last_rowid),
                    )
                    connection.execute(
                        """
                        UPDATE messages
                        SET raw_json = NULL
                        WHERE rowid BETWEEN ? AND ?
                          AND raw_json IS NOT NULL
                          AND (
                            (? = 1 AND has_media = 0 AND source = 'telegram' AND is_imported = 0 AND last_event_type != 'import')
                            OR (? IS NOT NULL AND sent_at < ?)
                          )
                        """,
                        (
                            first_rowid,
                            last_rowid,
                            clear_plain_flag,
                            raw_json_cutoff_sent_at,
                            raw_json_cutoff_sent_at,
                        ),
                    )
                commit_if_needed()
                backfilled_batches += 1
                checkpoint_if_needed(backfilled_batches)

        if has_messages:
            begin_if_needed()
            current_max = int(connection.execute("SELECT COALESCE(MAX(event_seq), 0) FROM messages").fetchone()[0])
            hwm = max(hwm, current_max, _get_int_meta(connection, LAST_EVENT_SEQ_META))
            _set_meta(connection, LAST_EVENT_SEQ_META, str(hwm))
            commit_if_needed()

            orphan_batches = 0
            while True:
                orphans = connection.execute(
                    """
                    SELECT rowid, deleted_at, edited_at
                    FROM messages
                    WHERE event_seq <= 0
                    ORDER BY sent_at ASC, rowid ASC
                    LIMIT ?
                    """,
                    (batch_size,),
                ).fetchall()
                if not orphans:
                    break
                begin_if_needed()
                updates: list[tuple[int, str, int]] = []
                for row in orphans:
                    hwm += 1
                    inferred_type = "delete" if row[1] else ("edit" if row[2] else "new")
                    updates.append((hwm, inferred_type, int(row[0])))
                connection.executemany(
                    "UPDATE messages SET event_seq = ?, last_event_type = ? WHERE rowid = ?",
                    updates,
                )
                _set_meta(connection, LAST_EVENT_SEQ_META, str(hwm))
                commit_if_needed()
                orphan_assigned += len(updates)
                orphan_batches += 1
                checkpoint_if_needed(orphan_batches)

            invalid_count = int(
                connection.execute("SELECT COUNT(*) FROM messages WHERE event_seq <= 0").fetchone()[0]
            )
            if invalid_count != 0:
                raise RuntimeError(f"Schema v23 migration failed: {invalid_count} messages still have event_seq <= 0")

            begin_if_needed()
            connection.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_event_seq
                ON messages(event_seq)
                WHERE event_seq > 0
                """
            )
            final_max = int(
                connection.execute("SELECT COALESCE(MAX(event_seq), 0) FROM messages WHERE event_seq > 0").fetchone()[0]
            )
            hwm = max(hwm, final_max, _get_int_meta(connection, LAST_EVENT_SEQ_META))
            _set_meta(connection, LAST_EVENT_SEQ_META, str(hwm))
            commit_if_needed()

        if has_users and _column_exists(connection, "users", "raw_json"):
            user_last_rowid = 0
            user_batches = 0
            while True:
                urows = connection.execute(
                    "SELECT rowid FROM users WHERE rowid > ? AND raw_json IS NOT NULL ORDER BY rowid ASC LIMIT ?",
                    (user_last_rowid, batch_size),
                ).fetchall()
                if not urows:
                    break
                u_first = int(urows[0][0])
                user_last_rowid = int(urows[-1][0])
                begin_if_needed()
                connection.execute(
                    "UPDATE users SET raw_json = NULL WHERE rowid BETWEEN ? AND ? AND raw_json IS NOT NULL",
                    (u_first, user_last_rowid),
                )
                commit_if_needed()
                user_batches += 1
                checkpoint_if_needed(user_batches)

        begin_if_needed()
        if has_events:
            connection.execute("DROP INDEX IF EXISTS idx_events_seq")
            connection.execute("DROP INDEX IF EXISTS idx_events_chat_msg")
            connection.execute("DROP TABLE events")
            if _table_exists(connection, "sqlite_sequence"):
                connection.execute("DELETE FROM sqlite_sequence WHERE name = 'events'")
        connection.execute("DELETE FROM meta WHERE key = ?", (V23_EVENTS_HWM_META,))
        _set_meta(connection, LAST_EVENT_SEQ_META, str(hwm))
        commit_if_needed()
        checkpoint_if_needed(1, force=True)

        return {
            "last_event_seq": hwm,
            "backfilled_batches": backfilled_batches,
            "orphan_assigned": orphan_assigned,
        }
    finally:
        if changed_secure_delete:
            if connection.in_transaction:
                connection.rollback()
            connection.execute(f"PRAGMA secure_delete = {secure_delete_token}")


def _migration_23(connection: sqlite3.Connection) -> None:
    migrate_v23_phased(connection, commit_batches=False)


def _table_exists(connection: sqlite3.Connection, table: str) -> bool:
    row = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table,),
    ).fetchone()
    return row is not None


def _column_exists(connection: sqlite3.Connection, table: str, column: str) -> bool:
    if not _table_exists(connection, table):
        return False
    rows = connection.execute(f"PRAGMA table_info({table})").fetchall()
    return any(str(row[1]) == column for row in rows)


def _get_int_meta(connection: sqlite3.Connection, key: str) -> int:
    if not _table_exists(connection, "meta"):
        return 0
    row = connection.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    if row is None or row[0] is None:
        return 0
    try:
        return max(0, int(row[0]))
    except (TypeError, ValueError):
        return 0


def _set_meta(connection: sqlite3.Connection, key: str, value: str) -> None:
    connection.execute(
        "INSERT INTO meta(key, value) VALUES(?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, value),
    )


def _ensure_column(connection: sqlite3.Connection, table: str, column: str, definition: str) -> None:
    if not _table_exists(connection, table):
        return
    rows = connection.execute(f"PRAGMA table_info({table})").fetchall()
    names = {str(row[1]) for row in rows}
    if column not in names:
        connection.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


MIGRATIONS: dict[int, Migration] = {
    13: _migration_13,
    14: _migration_14,
    15: _migration_15,
    16: _migration_16,
    17: _migration_17,
    18: _migration_18,
    19: _migration_19,
    20: _migration_20,
    21: _migration_21,
    22: _migration_22,
    23: _migration_23,
}


def _legacy_daily_summary_records_run_id_is_unique(connection: sqlite3.Connection) -> bool:
    if not _table_exists(connection, "daily_summary_records"):
        return False
    row = connection.execute(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'daily_summary_records'"
    ).fetchone()
    return bool(row and row[0] and "run_id TEXT NOT NULL UNIQUE" in str(row[0]))


def _migrate_daily_summary_records_run_id_unique(connection: sqlite3.Connection) -> None:
    connection.executescript(
        """
        BEGIN IMMEDIATE;
        ALTER TABLE daily_summary_records RENAME TO daily_summary_records_old_unique;
        CREATE TABLE daily_summary_records (
          summary_id TEXT PRIMARY KEY,
          run_id TEXT NOT NULL,
          package_run_id TEXT,
          date TEXT,
          timezone TEXT,
          scope_json TEXT,
          tags_json TEXT,
          tags_csv TEXT,
          important INTEGER NOT NULL DEFAULT 0,
          record_type TEXT NOT NULL DEFAULT 'summary',
          provider TEXT,
          title TEXT,
          content_md TEXT NOT NULL,
          content_json TEXT,
          summary_path TEXT,
          origin_count INTEGER NOT NULL DEFAULT 0,
          group_count INTEGER NOT NULL DEFAULT 0,
          image_count INTEGER NOT NULL DEFAULT 0,
          content_length INTEGER NOT NULL DEFAULT 0,
          deleted_at TEXT,
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL
        );
        INSERT INTO daily_summary_records(
          summary_id, run_id, package_run_id, date, timezone, scope_json,
          tags_json, tags_csv, important, record_type, provider, title, content_md, content_json,
          summary_path, origin_count, group_count, image_count, content_length,
          deleted_at, created_at, updated_at
        )
        SELECT
          summary_id, run_id, package_run_id, date, timezone, scope_json,
          tags_json,
          (
            SELECT CASE
              WHEN json_valid(daily_summary_records_old_unique.tags_json)
              THEN (SELECT group_concat(value, ',') FROM json_each(daily_summary_records_old_unique.tags_json))
              ELSE NULL
            END
          ),
          important,
          CASE
            WHEN content_json IS NOT NULL AND content_json != '' AND json_valid(content_json)
            THEN COALESCE(CAST(json_extract(content_json, '$.record_type') AS TEXT), 'summary')
            ELSE 'summary'
          END,
          provider, title, content_md, content_json,
          summary_path, origin_count, group_count, image_count, content_length,
          NULL, created_at, updated_at
        FROM daily_summary_records_old_unique;
        DROP TABLE daily_summary_records_old_unique;
        CREATE INDEX IF NOT EXISTS idx_daily_summary_records_date ON daily_summary_records(date, created_at);
        CREATE INDEX IF NOT EXISTS idx_daily_summary_records_package ON daily_summary_records(package_run_id, created_at);
        CREATE INDEX IF NOT EXISTS idx_daily_summary_records_important ON daily_summary_records(important, created_at);
        CREATE INDEX IF NOT EXISTS idx_daily_summary_records_type_date ON daily_summary_records(record_type, date, created_at);
        COMMIT;
        """
    )


def ensure_legacy_pre_v22_schema(connection: sqlite3.Connection) -> None:
    if _table_exists(connection, "origins") and not _column_exists(connection, "origins", "archived_at"):
        connection.execute("ALTER TABLE origins ADD COLUMN archived_at TEXT")
    if _table_exists(connection, "origins") and not _column_exists(connection, "origins", "last_message_at"):
        connection.execute("ALTER TABLE origins ADD COLUMN last_message_at TEXT")
    if _table_exists(connection, "origins") and not _column_exists(connection, "origins", "important"):
        connection.execute("ALTER TABLE origins ADD COLUMN important INTEGER NOT NULL DEFAULT 0")
    if _table_exists(connection, "backup_policies") and not _column_exists(connection, "backup_policies", "tags"):
        connection.execute("ALTER TABLE backup_policies ADD COLUMN tags TEXT")
    _ensure_column(connection, 
        "backup_policies",
        "download_stickers",
        "INTEGER NOT NULL DEFAULT 0",
    )
    _ensure_column(connection, "daily_package_runs", "progress_total", "INTEGER NOT NULL DEFAULT 0")
    _ensure_column(connection, "daily_package_runs", "progress_current", "INTEGER NOT NULL DEFAULT 0")
    _ensure_column(connection, "daily_package_runs", "progress_label", "TEXT")
    _ensure_column(connection, "daily_package_runs", "progress_json", "TEXT")
    _ensure_column(connection, "daily_summary_runs", "progress_total", "INTEGER NOT NULL DEFAULT 0")
    _ensure_column(connection, "daily_summary_runs", "progress_current", "INTEGER NOT NULL DEFAULT 0")
    _ensure_column(connection, "daily_summary_runs", "progress_label", "TEXT")
    _ensure_column(connection, "daily_summary_runs", "progress_json", "TEXT")
    if not _table_exists(connection, "daily_summary_jobs"):
        connection.execute(
            """
            CREATE TABLE daily_summary_jobs (
              job_id TEXT PRIMARY KEY,
              status TEXT NOT NULL,
              date TEXT,
              timezone TEXT,
              scope_json TEXT,
              package_run_id TEXT,
              summary_run_id TEXT,
              provider TEXT,
              progress_total INTEGER NOT NULL DEFAULT 0,
              progress_current INTEGER NOT NULL DEFAULT 0,
              progress_label TEXT,
              progress_json TEXT,
              cancel_requested_at TEXT,
              error TEXT,
              started_at TEXT NOT NULL,
              finished_at TEXT,
              updated_at TEXT NOT NULL
            )
            """
        )
    if _legacy_daily_summary_records_run_id_is_unique(connection):
        _migrate_daily_summary_records_run_id_unique(connection)
    if _table_exists(connection, "daily_summary_records") and not _column_exists(connection, "daily_summary_records", "tags_csv"):
        connection.execute("ALTER TABLE daily_summary_records ADD COLUMN tags_csv TEXT")
        connection.execute(
            """
            UPDATE daily_summary_records
            SET tags_csv = (
              SELECT group_concat(value, ',')
              FROM json_each(daily_summary_records.tags_json)
            )
            WHERE tags_json IS NOT NULL AND tags_json != '' AND json_valid(tags_json)
            """
        )
    _ensure_column(connection, "daily_summary_records", "deleted_at", "TEXT")
    if _table_exists(connection, "delivery_outbox") and _column_exists(connection, "delivery_outbox", "content_kind"):
        needs_outbox_repair = (
            not _column_exists(connection, "delivery_outbox", "claim_token")
            or not _column_exists(connection, "delivery_outbox", "send_random_id")
            or connection.execute(
                "SELECT 1 FROM delivery_outbox WHERE send_random_id IS NULL LIMIT 1"
            ).fetchone()
            is not None
        )
        if needs_outbox_repair:
            if connection.in_transaction:
                connection.commit()
            connection.execute("BEGIN IMMEDIATE")
            try:
                _migration_20(connection)
                connection.commit()
            except Exception:
                connection.rollback()
                raise
    if _table_exists(connection, "media_download_jobs"):
        needs_media_jobs_repair = (
            not _column_exists(connection, "media_download_jobs", "replace_existing")
            or not _column_exists(connection, "media_download_jobs", "target_edited_at")
            or not _column_exists(connection, "media_download_jobs", "pending_file_path")
        )
        if needs_media_jobs_repair:
            if connection.in_transaction:
                connection.commit()
            connection.execute("BEGIN IMMEDIATE")
            try:
                _migration_21(connection)
                connection.commit()
            except Exception:
                connection.rollback()
                raise


def migrate_legacy_v1_to_v2(connection: sqlite3.Connection, schema_sql: str) -> None:
    connection.executescript(
        """
        DROP TRIGGER IF EXISTS messages_ai;
        DROP TRIGGER IF EXISTS messages_ad;
        DROP TRIGGER IF EXISTS messages_au;
        DROP TABLE IF EXISTS message_fts;
        ALTER TABLE chats RENAME TO chats_v1;
        ALTER TABLE users RENAME TO users_v1;
        ALTER TABLE messages RENAME TO messages_v1;
        ALTER TABLE events RENAME TO events_v1;
        """
    )
    connection.executescript(schema_sql)
    connection.execute(
        """
        INSERT INTO accounts(source, account_id, display_name, kind, updated_at, raw_json)
        VALUES('telegram', 'default', 'default', 'telegram', datetime('now'), NULL)
        """
    )
    connection.execute(
        """
        INSERT INTO chats(source, account_id, chat_id, title, username, kind, updated_at, raw_json)
        SELECT source, 'default', chat_id, title, username, kind, updated_at, raw_json FROM chats_v1
        """
    )
    connection.execute(
        """
        INSERT INTO users(source, account_id, user_id, username, display_name, is_bot, updated_at, raw_json)
        SELECT source, 'default', user_id, username, display_name, is_bot, updated_at, raw_json FROM users_v1
        """
    )
    connection.execute(
        """
        INSERT INTO messages(
          source, account_id, chat_id, message_id, topic_id, sender_id, sender_name,
          sender_username, sent_at, edited_at, ingested_at, deleted_at, text, has_media,
          media_kind, grouped_id, reply_to_message_id, forward_from_id, forward_from_name,
          permalink, reactions_json, raw_json, version
        )
        SELECT
          source, 'default', chat_id, message_id, topic_id, sender_id, sender_name,
          sender_username, sent_at, edited_at, ingested_at, deleted_at, text, has_media,
          media_kind, grouped_id, reply_to_message_id, forward_from_id, forward_from_name,
          permalink, reactions_json, raw_json, version
        FROM messages_v1
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS events (
          seq INTEGER PRIMARY KEY AUTOINCREMENT,
          source TEXT NOT NULL,
          account_id TEXT NOT NULL DEFAULT 'default',
          event_type TEXT NOT NULL,
          chat_id INTEGER NOT NULL,
          message_id INTEGER,
          event_at TEXT NOT NULL,
          payload_json TEXT NOT NULL
        )
        """
    )
    connection.execute(
        """
        INSERT INTO events(seq, source, account_id, event_type, chat_id, message_id, event_at, payload_json)
        SELECT seq, source, 'default', event_type, chat_id, message_id, event_at, payload_json FROM events_v1
        """
    )
    connection.executescript(
        """
        DROP TABLE chats_v1;
        DROP TABLE users_v1;
        DROP TABLE messages_v1;
        DROP TABLE events_v1;
        """
    )
