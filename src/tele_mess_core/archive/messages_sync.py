from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone as dt_timezone
import functools
from importlib import resources
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import threading
import time
from typing import Any, Callable, Iterable
import uuid

try:
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]

from tele_mess_core.media import (
    classify_media_type,
    media_file_extension,
    media_filename,
    media_filename_contains,
    normalize_file_extension_filter,
    normalize_media_type_filter,
)
from tele_mess_core.models import (
    AccountAuthRecord,
    AccountRecord,
    BackupPolicyRecord,
    CaptureCursorRecord,
    ChatRecord,
    DEFAULT_TIMEZONE,
    DailyMessagePointRecord,
    DailyPackageRunRecord,
    DailyPackageScheduleRecord,
    DailySummaryDeliveryRecord,
    DailySummaryJobRecord,
    DailySummaryRecord,
    DailySummaryRunRecord,
    MediaFileRecord,
    MessageRecord,
    OperationEventRecord,
    OriginRecord,
    ParticipantRecord,
    SOURCE_TELEGRAM,
    UserRecord,
    utc_now_iso,
)
from tele_mess_core.archive.base import _bounded_limit, _like_pattern, _row_to_dict
from tele_mess_core.archive.migrations import LAST_EVENT_SEQ_META

# Compact message projection shared by the read-only message queries; a topic's
# origin_title is prefixed with its parent group title.
_MESSAGE_VIEW_COLUMNS = """
    m.rowid AS row_id, m.account_id, m.chat_id, m.message_id, m.topic_id,
    m.sender_name, m.sender_username, m.sent_at, m.edited_at, m.deleted_at, m.text,
    m.media_kind, m.reply_to_message_id, m.forward_from_name, m.permalink,
    COALESCE(parent.title || ' / ' || o.title, o.title, c.title) AS origin_title
"""
_MESSAGE_VIEW_JOINS = """
    LEFT JOIN chats c
      ON c.source = m.source
     AND c.account_id = m.account_id
     AND c.chat_id = m.chat_id
    LEFT JOIN origins o
      ON o.source = m.source
     AND o.account_id = m.account_id
     AND o.origin_id = m.chat_id
     AND o.topic_id = COALESCE(m.topic_id, 0)
    LEFT JOIN origins parent
      ON parent.source = o.source
     AND parent.account_id = o.account_id
     AND parent.origin_id = o.origin_id
     AND parent.topic_id = 0
     AND o.topic_id != 0
"""


class MessagesSyncMixin:
    """Message ingestion/mutation with monotonic event_seq allocation, /sync projections, and FTS5 queries."""

    def _allocate_event_seq_unlocked(self) -> int:
        if not self._conn.in_transaction:
            raise RuntimeError("_allocate_event_seq_unlocked requires an active write transaction")
        row = self._conn.execute(
            "SELECT value FROM meta WHERE key = ?",
            (LAST_EVENT_SEQ_META,),
        ).fetchone()
        current = 0
        if row is not None and row["value"] is not None:
            try:
                current = max(0, int(row["value"]))
            except (TypeError, ValueError):
                current = 0
        if current <= 0:
            max_row = self._conn.execute(
                "SELECT COALESCE(MAX(event_seq), 0) FROM messages WHERE event_seq > 0"
            ).fetchone()
            current = max(current, int(max_row[0]) if max_row is not None else 0)
        next_seq = current + 1
        self._conn.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (LAST_EVENT_SEQ_META, str(next_seq)),
        )
        return next_seq

    def upsert_message(self, message: MessageRecord, event_type: str) -> int:
        now = message.ingested_at or utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                event_seq = self._allocate_event_seq_unlocked()
                self._upsert_message_row_unlocked(message, event_type, now, event_seq=event_seq)
                self._conn.commit()
                return event_seq
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def upsert_message_if_policy_enabled(
        self,
        *,
        source: str,
        account_id: str,
        chat_id: int,
        topic_id: int,
        event_type: str,
        build_record: Callable[[dict[str, Any]], MessageRecord],
        build_media_job: Callable[[dict[str, Any], MessageRecord], dict[str, Any] | None] | None = None,
        expected_generation: int | None = None,
        chat_record: ChatRecord | None = None,
        user_record: UserRecord | None = None,
        update_capture_cursor: bool = False,
    ) -> tuple[int, dict[str, Any]] | None:
        """Atomically resolve effective backup policy, build the message from it, and insert/update in one write transaction."""
        pending_cleanup_job: tuple[str, int] | None = None
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is not None and not self._account_generation_matches_unlocked(
                    source,
                    account_id,
                    expected_generation,
                ):
                    self._conn.rollback()
                    return None
                effective_policy, _source = self._resolve_effective_backup_policy_unlocked(
                    source,
                    account_id,
                    chat_id,
                    topic_id=int(topic_id or 0),
                )
                if not effective_policy.get("enabled"):
                    self._conn.rollback()
                    return None
                message = build_record(effective_policy)
                now = message.ingested_at or utc_now_iso()
                prev_row = self._conn.execute(
                    """
                    SELECT edited_at, deleted_at
                    FROM messages
                    WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?
                    """,
                    (message.source, message.account_id, message.chat_id, message.message_id),
                ).fetchone()
                prev_edited_at = str(prev_row["edited_at"]) if (prev_row is not None and prev_row["edited_at"]) else None
                prev_deleted = prev_row is not None and prev_row["deleted_at"] is not None
                has_newer_edit = (
                    prev_row is not None
                    and message.edited_at is not None
                    and (prev_edited_at is None or str(message.edited_at) > prev_edited_at)
                )
                is_stale_edit = (
                    prev_edited_at is not None
                    and (message.edited_at is None or str(message.edited_at) < prev_edited_at)
                )
                accepted_edited_at = prev_edited_at if is_stale_edit else (message.edited_at or prev_edited_at)
                event_seq = self._allocate_event_seq_unlocked()
                self._upsert_message_row_unlocked(message, event_type, now, event_seq=event_seq)
                if build_media_job is not None and not is_stale_edit and not prev_deleted:
                    job_spec = build_media_job(effective_policy, message)
                    should_replace = has_newer_edit or (event_type == "edit")
                    if job_spec is not None and bool(job_spec.get("only_if_replace")) and not should_replace:
                        job_spec = None
                    skip_reason = str(job_spec.get("skip_reason") or "") if job_spec is not None else ""
                    if job_spec is not None and not skip_reason:
                        self._enqueue_media_download_job_unlocked(
                            source=message.source,
                            account_id=message.account_id,
                            chat_id=message.chat_id,
                            message_id=message.message_id,
                            topic_id=int(message.topic_id or 0),
                            media_kind=job_spec.get("media_kind"),
                            is_sticker_like=bool(job_spec.get("is_sticker_like", False)),
                            max_attempts=int(job_spec.get("max_attempts", 8)),
                            replace_existing=bool(job_spec.get("replace_existing", False)) or should_replace,
                            target_edited_at=accepted_edited_at,
                            now=now,
                        )
                    elif skip_reason:
                        supersede_flag = (
                            bool(job_spec["supersede_existing_media"])
                            if (job_spec is not None and "supersede_existing_media" in job_spec)
                            else should_replace
                        )
                        pending_cleanup_job = self._record_skipped_media_job_unlocked(
                            source=message.source,
                            account_id=message.account_id,
                            chat_id=message.chat_id,
                            message_id=message.message_id,
                            topic_id=int(message.topic_id or 0),
                            media_kind=job_spec.get("media_kind") if job_spec else message.media_kind,
                            is_sticker_like=bool(job_spec.get("is_sticker_like", False)) if job_spec else False,
                            max_attempts=int(job_spec.get("max_attempts", 8)) if job_spec else 8,
                            target_edited_at=accepted_edited_at,
                            reason=skip_reason,
                            supersede_existing_media=supersede_flag,
                            now=now,
                        )
                    elif should_replace:
                        pending_cleanup_job = self._invalidate_media_jobs_on_edit_unlocked(
                            source=message.source,
                            account_id=message.account_id,
                            chat_id=message.chat_id,
                            message_id=message.message_id,
                            reason="media_removed_on_edit",
                            supersede_existing_media=not bool(message.has_media),
                            now=now,
                        )
                if chat_record is not None:
                    self._upsert_chat_unlocked(chat_record, chat_record.updated_at or now)
                if user_record is not None:
                    self._upsert_user_unlocked(user_record, user_record.updated_at or now)
                if update_capture_cursor:
                    self._upsert_capture_cursor_unlocked(
                        CaptureCursorRecord(
                            source=message.source,
                            account_id=message.account_id,
                            origin_id=message.chat_id,
                            topic_id=int(message.topic_id or 0),
                            last_message_id=message.message_id,
                            last_message_at=message.sent_at,
                            updated_at=now,
                        ),
                        now,
                    )
                self._conn.commit()
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise
        if pending_cleanup_job is not None:
            self.cleanup_media_download_pending_path(
                pending_cleanup_job[0],
                expected_claim_token=pending_cleanup_job[1],
                require_downloading=False,
                expected_generation=expected_generation,
            )
        return event_seq, effective_policy

    def get_message(
        self,
        source: str,
        account_id: str,
        chat_id: int,
        message_id: int,
    ) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT source, account_id, chat_id, message_id, topic_id, sender_id, sender_name,
                       sender_username, sent_at, edited_at, ingested_at, deleted_at, text,
                       has_media, media_kind, grouped_id, reply_to_message_id, forward_from_id,
                       forward_from_name, permalink, reactions_json, raw_json, version
                FROM messages
                WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?
                """,
                (source, account_id, chat_id, message_id),
            ).fetchone()
        if row is None:
            return None
        return _row_to_dict(row, json_fields={"reactions_json", "raw_json"}, bool_fields={"has_media"})

    def _upsert_message_row_unlocked(
        self,
        message: MessageRecord,
        event_type: str,
        now: str,
        *,
        event_seq: int,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO messages(
              source, account_id, chat_id, message_id, topic_id, sender_id, sender_name, sender_username,
              sent_at, edited_at, ingested_at, deleted_at, text, has_media, media_kind,
              grouped_id, reply_to_message_id, forward_from_id, forward_from_name, permalink,
              reactions_json, raw_json, version, event_seq, last_event_type, last_event_at, is_imported
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, NULL, ?)
            ON CONFLICT(source, account_id, chat_id, message_id) DO UPDATE SET
              topic_id = excluded.topic_id,
              sender_id = excluded.sender_id,
              sender_name = excluded.sender_name,
              sender_username = excluded.sender_username,
              sent_at = excluded.sent_at,
              edited_at = CASE
                WHEN excluded.edited_at IS NULL THEN messages.edited_at
                WHEN messages.edited_at IS NULL OR excluded.edited_at >= messages.edited_at
                THEN excluded.edited_at
                ELSE messages.edited_at
              END,
              ingested_at = CASE
                WHEN excluded.ingested_at >= messages.ingested_at THEN excluded.ingested_at
                ELSE messages.ingested_at
              END,
              deleted_at = CASE
                WHEN excluded.deleted_at IS NULL THEN messages.deleted_at
                WHEN messages.deleted_at IS NULL OR excluded.deleted_at >= messages.deleted_at
                THEN excluded.deleted_at
                ELSE messages.deleted_at
              END,
              text = CASE
                WHEN messages.edited_at IS NULL
                  OR (excluded.edited_at IS NOT NULL AND excluded.edited_at >= messages.edited_at)
                THEN excluded.text ELSE messages.text
              END,
              has_media = CASE
                WHEN messages.edited_at IS NULL
                  OR (excluded.edited_at IS NOT NULL AND excluded.edited_at >= messages.edited_at)
                THEN excluded.has_media ELSE messages.has_media
              END,
              media_kind = CASE
                WHEN messages.edited_at IS NULL
                  OR (excluded.edited_at IS NOT NULL AND excluded.edited_at >= messages.edited_at)
                THEN excluded.media_kind ELSE messages.media_kind
              END,
              grouped_id = CASE
                WHEN messages.edited_at IS NULL
                  OR (excluded.edited_at IS NOT NULL AND excluded.edited_at >= messages.edited_at)
                THEN excluded.grouped_id ELSE messages.grouped_id
              END,
              reply_to_message_id = CASE
                WHEN messages.edited_at IS NULL
                  OR (excluded.edited_at IS NOT NULL AND excluded.edited_at >= messages.edited_at)
                THEN excluded.reply_to_message_id ELSE messages.reply_to_message_id
              END,
              forward_from_id = CASE
                WHEN messages.edited_at IS NULL
                  OR (excluded.edited_at IS NOT NULL AND excluded.edited_at >= messages.edited_at)
                THEN excluded.forward_from_id ELSE messages.forward_from_id
              END,
              forward_from_name = CASE
                WHEN messages.edited_at IS NULL
                  OR (excluded.edited_at IS NOT NULL AND excluded.edited_at >= messages.edited_at)
                THEN excluded.forward_from_name ELSE messages.forward_from_name
              END,
              permalink = COALESCE(excluded.permalink, messages.permalink),
              reactions_json = CASE
                WHEN ? = 'backfill'
                THEN COALESCE(messages.reactions_json, excluded.reactions_json)
                ELSE COALESCE(excluded.reactions_json, messages.reactions_json)
              END,
              raw_json = CASE
                WHEN (messages.is_imported = 1 OR excluded.is_imported = 1)
                  AND excluded.raw_json IS NULL
                THEN messages.raw_json
                WHEN messages.edited_at IS NULL
                  OR (excluded.edited_at IS NOT NULL AND excluded.edited_at >= messages.edited_at)
                THEN excluded.raw_json ELSE messages.raw_json
              END,
              version = messages.version + 1,
              event_seq = excluded.event_seq,
              last_event_type = excluded.last_event_type,
              last_event_at = CASE
                WHEN excluded.ingested_at >= messages.ingested_at THEN NULL
                ELSE excluded.ingested_at
              END,
              is_imported = CASE
                WHEN messages.is_imported = 1 OR excluded.is_imported = 1 THEN 1
                ELSE 0
              END
            """,
            (
                message.source,
                message.account_id,
                message.chat_id,
                message.message_id,
                message.topic_id,
                message.sender_id,
                message.sender_name,
                message.sender_username,
                message.sent_at,
                message.edited_at,
                now,
                message.deleted_at,
                message.text,
                int(message.has_media),
                message.media_kind,
                message.grouped_id,
                message.reply_to_message_id,
                message.forward_from_id,
                message.forward_from_name,
                message.permalink,
                message.reactions_json,
                message.raw_json,
                event_seq,
                event_type,
                1 if event_type == "import" else 0,
                event_type,
            ),
        )

    def mark_deleted(
        self,
        source: str,
        chat_id: int,
        message_ids: list[int],
        event_at: str | None = None,
        raw_payload: dict[str, Any] | None = None,
        account_id: str = "default",
        expected_generation: int | None = None,
    ) -> list[int]:
        at = event_at or utc_now_iso()
        seqs: list[int] = []
        post_commit_cleanups: list[tuple[str, int]] = []
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is not None and not self._account_generation_matches_unlocked(
                    source,
                    account_id,
                    expected_generation,
                ):
                    self._conn.rollback()
                    return []
                for message_id in message_ids:
                    exists = self._conn.execute(
                        "SELECT 1 FROM messages WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?",
                        (source, account_id, chat_id, message_id),
                    ).fetchone()
                    if exists is None:
                        continue
                    seq = self._allocate_event_seq_unlocked()
                    self._conn.execute(
                        """
                        UPDATE messages
                        SET deleted_at = ?,
                            ingested_at = ?,
                            version = version + 1,
                            event_seq = ?,
                            last_event_type = 'delete',
                            last_event_at = NULL
                        WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?
                        """,
                        (at, at, seq, source, account_id, chat_id, message_id),
                    )
                    post_commit_cleanups.extend(
                        self._cancel_pending_media_jobs_for_message_unlocked(
                            source=source,
                            account_id=account_id,
                            chat_id=chat_id,
                            message_id=message_id,
                            reason="message_deleted",
                            now=at,
                        )
                    )
                    seqs.append(seq)
                if seqs:
                    self._conn.commit()
                else:
                    self._conn.rollback()
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise
        for cleanup_job_id, cleanup_token in post_commit_cleanups:
            self.cleanup_media_download_pending_path(
                cleanup_job_id,
                expected_claim_token=cleanup_token,
                require_downloading=False,
                expected_generation=expected_generation,
            )
        return seqs

    def mark_deleted_without_chat(
        self,
        source: str,
        account_id: str,
        message_ids: list[int],
        event_at: str | None = None,
        raw_payload: dict[str, Any] | None = None,
        inflight_chat_ids_by_message: dict[int, set[int]] | None = None,
    ) -> list[int]:
        """Mark deleted non-channel messages (DM / basic group UpdateDeleteMessages with chat_id=None) when unique."""
        seqs, _resolved = self.resolve_and_mark_deleted_without_chat(
            source=source,
            account_id=account_id,
            message_ids=message_ids,
            inflight_chat_ids_by_message=inflight_chat_ids_by_message,
            event_at=event_at,
            raw_payload=raw_payload,
        )
        return seqs

    def resolve_and_mark_deleted_without_chat(
        self,
        source: str,
        account_id: str,
        message_ids: list[int],
        *,
        inflight_chat_ids_by_message: dict[int, set[int]] | None = None,
        event_at: str | None = None,
        raw_payload: dict[str, Any] | None = None,
        expected_generation: int | None = None,
    ) -> tuple[list[int], dict[int, int]]:
        """Atomically merge DB and in-flight non-channel candidates and mark/return only unique chats."""
        at = event_at or utc_now_iso()
        seqs: list[int] = []
        resolved: dict[int, int] = {}
        post_commit_cleanups: list[tuple[str, int]] = []
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is not None and not self._account_generation_matches_unlocked(
                    source,
                    account_id,
                    expected_generation,
                ):
                    self._conn.rollback()
                    return [], {}
                for message_id in message_ids:
                    matches = self._conn.execute(
                        """
                        SELECT DISTINCT chat_id
                        FROM messages
                        WHERE source = ? AND account_id = ? AND message_id = ? AND chat_id > -1000000000000
                        LIMIT 2
                        """,
                        (source, account_id, message_id),
                    ).fetchall()
                    db_chat_ids = {int(row["chat_id"]) for row in matches}
                    mem_chat_ids = {
                        int(cid)
                        for cid in (inflight_chat_ids_by_message or {}).get(message_id, ())
                        if int(cid) > -1000000000000
                    }
                    combined_chat_ids = db_chat_ids | mem_chat_ids
                    if len(combined_chat_ids) != 1:
                        continue
                    chat_id = next(iter(combined_chat_ids))
                    resolved[message_id] = chat_id
                    if chat_id in db_chat_ids:
                        seq = self._allocate_event_seq_unlocked()
                        cur = self._conn.execute(
                            """
                            UPDATE messages
                            SET deleted_at = ?,
                                ingested_at = ?,
                                version = version + 1,
                                event_seq = ?,
                                last_event_type = 'delete',
                                last_event_at = NULL
                            WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?
                            """,
                            (at, at, seq, source, account_id, chat_id, message_id),
                        )
                        if cur.rowcount > 0:
                            post_commit_cleanups.extend(
                                self._cancel_pending_media_jobs_for_message_unlocked(
                                    source=source,
                                    account_id=account_id,
                                    chat_id=chat_id,
                                    message_id=message_id,
                                    reason="message_deleted",
                                    now=at,
                                )
                            )
                            seqs.append(seq)
                if seqs:
                    self._conn.commit()
                else:
                    self._conn.rollback()
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise
        for cleanup_job_id, cleanup_token in post_commit_cleanups:
            self.cleanup_media_download_pending_path(
                cleanup_job_id,
                expected_claim_token=cleanup_token,
                require_downloading=False,
                expected_generation=expected_generation,
            )
        return seqs, resolved

    def update_reactions(
        self,
        source: str,
        chat_id: int,
        message_id: int,
        reactions: Any,
        event_at: str | None = None,
        raw_payload: dict[str, Any] | None = None,
        account_id: str = "default",
        expected_generation: int | None = None,
    ) -> int | None:
        at = event_at or utc_now_iso()
        reactions_json = json.dumps(reactions, ensure_ascii=False, default=str)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is not None and not self._account_generation_matches_unlocked(
                    source,
                    account_id,
                    expected_generation,
                ):
                    self._conn.rollback()
                    return None
                exists = self._conn.execute(
                    "SELECT 1 FROM messages WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?",
                    (source, account_id, chat_id, message_id),
                ).fetchone()
                if exists is None:
                    self._conn.rollback()
                    return None
                seq = self._allocate_event_seq_unlocked()
                self._conn.execute(
                    """
                    UPDATE messages
                    SET reactions_json = ?,
                        ingested_at = ?,
                        version = version + 1,
                        event_seq = ?,
                        last_event_type = 'reaction',
                        last_event_at = NULL
                    WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?
                    """,
                    (reactions_json, at, seq, source, account_id, chat_id, message_id),
                )
                self._conn.commit()
                return seq
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def list_events(self, after: int = 0, limit: int = 500) -> dict[str, Any]:
        limit = _bounded_limit(limit)
        after_cursor = max(0, int(after))
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT
                  m.event_seq AS seq,
                  m.source,
                  m.account_id,
                  m.last_event_type AS event_type,
                  m.chat_id,
                  m.message_id,
                  COALESCE(m.last_event_at, m.ingested_at, m.sent_at) AS event_at,
                  m.topic_id,
                  m.sender_id,
                  m.sent_at,
                  m.edited_at,
                  m.deleted_at,
                  m.text,
                  m.has_media,
                  m.media_kind,
                  m.reactions_json
                FROM messages m
                WHERE m.event_seq > ?
                  AND m.event_seq > 0
                ORDER BY m.event_seq ASC
                LIMIT ?
                """,
                (after_cursor, limit),
            ).fetchall()
        events = [_projected_event_from_message_row(row) for row in rows]
        next_cursor = events[-1]["seq"] if events else after
        return {"items": events, "next_cursor": next_cursor, "has_more": len(events) == limit}

    def list_messages_after(self, after_event_seq: int = 0, limit: int = 500) -> dict[str, Any]:
        limit = _bounded_limit(limit)
        after_cursor = max(0, int(after_event_seq))
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT
                  m.event_seq AS event_seq,
                  m.source, m.account_id, m.chat_id, m.message_id, m.topic_id, m.sender_id, m.sender_name,
                  m.sender_username, m.sent_at, m.edited_at, m.ingested_at, m.deleted_at,
                  m.text, m.has_media, m.media_kind, m.grouped_id, m.reply_to_message_id,
                  m.forward_from_id, m.forward_from_name, m.permalink, m.reactions_json,
                  m.raw_json, m.version,
                  COALESCE(c.title, o.title) AS chat_title,
                  o.title AS origin_title
                FROM messages m
                LEFT JOIN chats c
                  ON c.source = m.source
                 AND c.account_id = m.account_id
                 AND c.chat_id = m.chat_id
                LEFT JOIN origins o
                  ON o.source = m.source
                 AND o.account_id = m.account_id
                 AND o.origin_id = m.chat_id
                 AND o.topic_id = COALESCE(m.topic_id, 0)
                WHERE m.event_seq > ?
                  AND m.event_seq > 0
                ORDER BY m.event_seq ASC
                LIMIT ?
                """,
                (after_cursor, limit),
            ).fetchall()
        messages = [_row_to_dict(row, json_fields={"reactions_json", "raw_json"}) for row in rows]
        next_cursor = messages[-1]["event_seq"] if messages else after_event_seq
        return {"items": messages, "next_cursor": next_cursor, "has_more": len(messages) == limit}

    def list_latest_messages(self, limit: int = 50) -> dict[str, Any]:
        limit = _bounded_limit(limit, max_limit=100)
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT
                  m.event_seq AS event_seq,
                  m.source, m.account_id, m.chat_id, m.message_id, m.topic_id, m.sender_id, m.sender_name,
                  m.sender_username, m.sent_at, m.edited_at, m.ingested_at, m.deleted_at,
                  m.text, m.has_media, m.media_kind, m.grouped_id, m.reply_to_message_id,
                  m.forward_from_id, m.forward_from_name, m.permalink, m.reactions_json,
                  m.raw_json, m.version,
                  COALESCE(c.title, o.title) AS chat_title,
                  o.title AS origin_title
                FROM messages m
                LEFT JOIN chats c
                  ON c.source = m.source
                 AND c.account_id = m.account_id
                 AND c.chat_id = m.chat_id
                LEFT JOIN origins o
                  ON o.source = m.source
                 AND o.account_id = m.account_id
                 AND o.origin_id = m.chat_id
                 AND o.topic_id = COALESCE(m.topic_id, 0)
                WHERE m.event_seq > 0
                ORDER BY m.sent_at DESC, m.event_seq DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        messages = [_row_to_dict(row, json_fields={"reactions_json", "raw_json"}) for row in rows]
        next_cursor = max((item["event_seq"] for item in messages), default=0)
        return {"items": messages, "next_cursor": next_cursor, "has_more": len(messages) == limit}

    def list_chats(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT source, account_id, chat_id, title, username, kind, updated_at, raw_json FROM chats ORDER BY account_id, title"
            ).fetchall()
        return [_row_to_dict(row, json_fields={"raw_json"}) for row in rows]

    def list_accounts(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT source, account_id, display_name, kind, updated_at, raw_json FROM accounts ORDER BY source, account_id"
            ).fetchall()
        return [_row_to_dict(row, json_fields={"raw_json"}) for row in rows]

    def search_messages(self, query: str, limit: int = 50) -> list[dict[str, Any]]:
        limit = _bounded_limit(limit, max_limit=100)
        sql = """
                SELECT m.*
                FROM message_fts f
                JOIN messages m ON m.rowid = f.rowid
                WHERE message_fts MATCH ?
                ORDER BY m.sent_at DESC
                LIMIT ?
                """
        with self._lock:
            try:
                rows = self._conn.execute(sql, (query, limit)).fetchall()
            except sqlite3.OperationalError as exc:
                if not _is_fts_query_syntax_error(exc):
                    raise
                rows = self._conn.execute(sql, (_fts_literal_query(query), limit)).fetchall()
        return [_row_to_dict(row, json_fields={"reactions_json", "raw_json"}) for row in rows]

    def query_messages(
        self,
        *,
        fts_query: str | None = None,
        text_terms: list[str] | None = None,
        account_id: str | None = None,
        origin_id: int | None = None,
        topic_id: int | None = None,
        sender: str | None = None,
        sent_from: str | None = None,
        sent_before: str | None = None,
        include_deleted: bool = False,
        descending: bool = True,
        after: tuple[str, int] | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Return compact message rows ordered by (sent_at, rowid).

        `after` is the (sent_at, row_id) of the last row of the previous page.
        """
        source_sql = "messages m"
        clauses: list[str] = []
        params: list[Any] = []
        if fts_query:
            # CROSS JOIN pins the full-text index as the outer loop.
            source_sql = "message_fts f CROSS JOIN messages m ON m.rowid = f.rowid"
            clauses.append("message_fts MATCH ?")
            params.append(fts_query)
        if text_terms and account_id is not None and origin_id is not None:
            # A substring scan of one origin reads only that origin through the
            # primary key.
            clauses.extend(("m.source = ?", "m.account_id = ?", "m.chat_id = ?"))
            params.extend((SOURCE_TELEGRAM, account_id, origin_id))
        else:
            # Every other query walks idx_messages_sent_at in order (or the
            # full-text index) and stops at the limit; unary plus keeps the
            # planner from skip-scanning the primary key and sorting instead.
            for column, value in (("+m.account_id", account_id), ("+m.chat_id", origin_id)):
                if value is not None:
                    clauses.append(f"{column} = ?")
                    params.append(value)
        if topic_id is not None:
            clauses.append("COALESCE(m.topic_id, 0) = ?")
            params.append(topic_id)
        if sent_from:
            clauses.append("m.sent_at >= ?")
            params.append(sent_from)
        if sent_before:
            clauses.append("m.sent_at < ?")
            params.append(sent_before)
        if not include_deleted:
            # Unary plus keeps the planner off idx_messages_deleted.
            clauses.append("+m.deleted_at IS NULL")
        for term in text_terms or []:
            clauses.append("m.text LIKE ? ESCAPE '\\'")
            params.append(_like_pattern(term))
        if sender:
            clauses.append("(m.sender_name LIKE ? ESCAPE '\\' OR m.sender_username LIKE ? ESCAPE '\\')")
            params.extend((_like_pattern(sender), _like_pattern(sender)))
        if after is not None:
            clauses.append(f"(m.sent_at, m.rowid) {'<' if descending else '>'} (?, ?)")
            params.extend(after)
        direction = "DESC" if descending else "ASC"
        sql = f"""
            SELECT {_MESSAGE_VIEW_COLUMNS}
            FROM {source_sql}
            {_MESSAGE_VIEW_JOINS}
            {"WHERE " + " AND ".join(clauses) if clauses else ""}
            ORDER BY m.sent_at {direction}, m.rowid {direction}
            LIMIT ?
        """
        params.append(_bounded_limit(limit))
        with self._lock:
            rows = self._conn.execute(sql, tuple(params)).fetchall()
        return [dict(row) for row in rows]

    def list_message_context(
        self,
        account_id: str,
        origin_id: int,
        message_id: int,
        *,
        before: int = 10,
        after: int = 10,
        include_deleted: bool = False,
    ) -> list[dict[str, Any]]:
        """Return a message with its neighbours in the same origin and topic, oldest first.

        `include_deleted` filters the neighbours only; the message itself is
        returned even when deleted so callers can tell deleted from missing.
        """
        base_sql = f"""
            SELECT {_MESSAGE_VIEW_COLUMNS}
            FROM messages m
            {_MESSAGE_VIEW_JOINS}
            WHERE m.source = ? AND m.account_id = ? AND m.chat_id = ?
        """
        key = (SOURCE_TELEGRAM, account_id, origin_id)
        deleted_sql = "" if include_deleted else " AND +m.deleted_at IS NULL"
        with self._lock:
            target = self._conn.execute(base_sql + " AND m.message_id = ?", (*key, message_id)).fetchone()
            if target is None:
                return []
            topic = target["topic_id"] or 0
            older = self._conn.execute(
                base_sql
                + " AND m.message_id < ? AND COALESCE(m.topic_id, 0) = ?"
                + deleted_sql
                + " ORDER BY m.message_id DESC LIMIT ?",
                (*key, message_id, topic, max(0, before)),
            ).fetchall()
            newer = self._conn.execute(
                base_sql
                + " AND m.message_id > ? AND COALESCE(m.topic_id, 0) = ?"
                + deleted_sql
                + " ORDER BY m.message_id ASC LIMIT ?",
                (*key, message_id, topic, max(0, after)),
            ).fetchall()
        return [dict(row) for row in (*reversed(older), target, *newer)]

    def content_overview(self) -> dict[str, Any]:
        """Return message, daily report, and message point ranges for read-only clients."""
        with self._lock:
            messages = self._conn.execute(
                """
                SELECT (SELECT MIN(sent_at) FROM messages) AS first_sent_at,
                       (SELECT MAX(sent_at) FROM messages) AS last_sent_at
                """
            ).fetchone()
            reports = self._conn.execute(
                """
                SELECT record_type, COUNT(*) AS count, MIN(date) AS date_from, MAX(date) AS date_to
                FROM daily_summary_records
                WHERE deleted_at IS NULL
                GROUP BY record_type
                ORDER BY record_type
                """
            ).fetchall()
            points = self._conn.execute(
                """
                SELECT COUNT(*) AS count, MIN(p.date) AS date_from, MAX(p.date) AS date_to
                FROM daily_message_points p
                JOIN daily_summary_runs r ON r.run_id = p.run_id
                WHERE r.status = 'completed'
                  AND NOT EXISTS (
                    SELECT 1 FROM daily_summary_jobs hidden_job
                    WHERE hidden_job.summary_run_id = p.run_id AND hidden_job.status != 'completed'
                  )
                """
            ).fetchone()
        return {
            "messages": dict(messages),
            "daily_reports": [dict(row) for row in reports],
            "message_points": dict(points),
        }


def _projected_event_from_message_row(row: sqlite3.Row) -> dict[str, Any]:
    event_type = str(row["event_type"] or "new")
    message_id = int(row["message_id"])
    if event_type == "delete":
        payload: dict[str, Any] = {
            "message_id": message_id,
            "deleted_at": row["deleted_at"],
        }
    elif event_type == "reaction":
        raw_reactions = row["reactions_json"]
        reactions: Any = None
        if isinstance(raw_reactions, str) and raw_reactions:
            try:
                reactions = json.loads(raw_reactions)
            except json.JSONDecodeError:
                reactions = raw_reactions
        payload = {
            "message_id": message_id,
            "reactions": reactions,
        }
    else:
        payload = {
            "source": row["source"],
            "account_id": row["account_id"],
            "chat_id": int(row["chat_id"]),
            "message_id": message_id,
            "topic_id": row["topic_id"],
            "sender_id": row["sender_id"],
            "sent_at": row["sent_at"],
            "edited_at": row["edited_at"],
            "deleted_at": row["deleted_at"],
            "text": row["text"],
            "has_media": bool(row["has_media"]),
            "media_kind": row["media_kind"],
        }
    return {
        "seq": int(row["seq"]),
        "source": row["source"],
        "account_id": row["account_id"],
        "event_type": event_type,
        "chat_id": int(row["chat_id"]),
        "message_id": message_id,
        "event_at": str(row["event_at"]),
        "payload_json": payload,
    }


def _message_payload(message: MessageRecord) -> dict[str, Any]:
    return {
        "source": message.source,
        "account_id": message.account_id,
        "chat_id": message.chat_id,
        "message_id": message.message_id,
        "topic_id": message.topic_id,
        "sender_id": message.sender_id,
        "sent_at": message.sent_at,
        "edited_at": message.edited_at,
        "deleted_at": message.deleted_at,
        "text": message.text,
        "has_media": message.has_media,
        "media_kind": message.media_kind,
    }


def _is_fts_query_syntax_error(exc: sqlite3.OperationalError) -> bool:
    message = str(exc).lower()
    return any(
        marker in message
        for marker in (
            "fts5: syntax error",
            "malformed match expression",
            "unterminated string",
            "no such column",
            "unknown special query",
        )
    )


def _fts_literal_query(query: str) -> str:
    quoted: list[str] = []
    safe_query = "".join(character if character >= " " else " " for character in query)
    for token in safe_query.split():
        escaped = token.replace('"', '""')
        quoted.append(f'"{escaped}"')
    return " ".join(quoted) or '""'
