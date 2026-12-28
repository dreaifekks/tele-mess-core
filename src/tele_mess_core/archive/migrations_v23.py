from __future__ import annotations

import hashlib
import sqlite3

LAST_EVENT_SEQ_META = "last_event_seq"
V23_EVENTS_HWM_META = "v23_events_hwm"
UPGRADE_PENDING_META = "upgrade_pending"
V23_DEFAULT_BATCH_SIZE = 5_000


def outbox_send_random_id(outbox_id: str) -> int:
    """Derive a deterministic non-zero signed 64-bit random_id for Telegram SendMessageRequest."""
    digest = hashlib.sha256(f"tele-mess-core:outbox:{outbox_id}".encode("utf-8")).digest()
    value = int.from_bytes(digest[:8], "big", signed=True)
    return value if value != 0 else 1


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
