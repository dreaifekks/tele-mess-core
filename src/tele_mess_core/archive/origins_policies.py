from __future__ import annotations

from typing import Any

try:
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]

from tele_mess_core.models import (
    BackupPolicyRecord,
    CaptureCursorRecord,
    ChatRecord,
    OriginRecord,
    ParticipantRecord,
    UserRecord,
    utc_now_iso,
)
from tele_mess_core.archive.base import _row_to_dict


class OriginsPoliciesMixin:
    """Chats, users, origins, backup policies, capture cursors, and participants."""

    def _upsert_chat_unlocked(self, chat: ChatRecord, now: str) -> None:
        self._conn.execute(
            """
            INSERT INTO chats(source, account_id, chat_id, title, username, kind, updated_at, raw_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source, account_id, chat_id) DO UPDATE SET
              title = excluded.title,
              username = excluded.username,
              kind = excluded.kind,
              updated_at = excluded.updated_at,
              raw_json = excluded.raw_json
            """,
            (chat.source, chat.account_id, chat.chat_id, chat.title, chat.username, chat.kind, now, chat.raw_json),
        )

    def upsert_chat(
        self,
        chat: ChatRecord,
        *,
        expected_generation: int | None = None,
    ) -> bool:
        now = chat.updated_at or utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is not None and not self._account_generation_matches_unlocked(
                    chat.source,
                    chat.account_id,
                    expected_generation,
                ):
                    self._conn.rollback()
                    return False
                self._upsert_chat_unlocked(chat, now)
                self._conn.commit()
                return True
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def _upsert_user_unlocked(self, user: UserRecord, now: str) -> None:
        self._conn.execute(
            """
            INSERT INTO users(source, account_id, user_id, username, display_name, is_bot, updated_at, raw_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source, account_id, user_id) DO UPDATE SET
              username = excluded.username,
              display_name = excluded.display_name,
              is_bot = excluded.is_bot,
              updated_at = excluded.updated_at,
              raw_json = excluded.raw_json
            """,
            (
                user.source,
                user.account_id,
                user.user_id,
                user.username,
                user.display_name,
                int(user.is_bot),
                now,
                user.raw_json,
            ),
        )

    def upsert_user(
        self,
        user: UserRecord,
        *,
        expected_generation: int | None = None,
    ) -> bool:
        now = user.updated_at or utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is not None and not self._account_generation_matches_unlocked(
                    user.source,
                    user.account_id,
                    expected_generation,
                ):
                    self._conn.rollback()
                    return False
                self._upsert_user_unlocked(user, now)
                self._conn.commit()
                return True
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def upsert_origin(self, origin: OriginRecord) -> None:
        now = origin.updated_at or utc_now_iso()
        discovered_at = origin.discovered_at or now
        with self._lock:
            archived_at = origin.archived_at
            if origin.topic_id and archived_at is None:
                row = self._conn.execute(
                    """
                    SELECT archived_at
                    FROM origins
                    WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id = 0
                    """,
                    (origin.source, origin.account_id, origin.origin_id),
                ).fetchone()
                if row and row["archived_at"]:
                    archived_at = row["archived_at"]
            self._conn.execute(
                """
                INSERT INTO origins(
                  source, account_id, origin_id, topic_id, origin_type, parent_origin_id,
                  title, username, is_forum, important, archived_at, last_message_at, discovered_at, updated_at, raw_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source, account_id, origin_id, topic_id) DO UPDATE SET
                  origin_type = excluded.origin_type,
                  parent_origin_id = excluded.parent_origin_id,
                  title = excluded.title,
                  username = excluded.username,
                  is_forum = excluded.is_forum,
                  important = CASE WHEN excluded.important = 1 THEN 1 ELSE origins.important END,
                  last_message_at = COALESCE(excluded.last_message_at, origins.last_message_at),
                  updated_at = excluded.updated_at,
                  raw_json = excluded.raw_json
                """,
                (
                    origin.source,
                    origin.account_id,
                    origin.origin_id,
                    origin.topic_id,
                    origin.origin_type,
                    origin.parent_origin_id,
                    origin.title,
                    origin.username,
                    int(origin.is_forum),
                    int(origin.important),
                    archived_at,
                    origin.last_message_at,
                    discovered_at,
                    now,
                    origin.raw_json,
                ),
            )
            self._conn.commit()

    def archive_origin(
        self,
        source: str,
        account_id: str,
        origin_id: int,
        topic_id: int = 0,
        archived: bool = True,
    ) -> int:
        at = utc_now_iso() if archived else None
        changed = 0
        with self._lock:
            if topic_id == 0:
                cur = self._conn.execute(
                    """
                    UPDATE origins
                    SET archived_at = ?, updated_at = ?
                    WHERE source = ? AND account_id = ? AND origin_id = ?
                    """,
                    (at, utc_now_iso(), source, account_id, origin_id),
                )
                changed += max(cur.rowcount, 0)
                if archived:
                    cur = self._conn.execute(
                        """
                        UPDATE backup_policies
                        SET enabled = 0, updated_at = ?
                        WHERE source = ? AND account_id = ? AND origin_id = ?
                        """,
                        (utc_now_iso(), source, account_id, origin_id),
                    )
                    changed += max(cur.rowcount, 0)
            else:
                cur = self._conn.execute(
                    """
                    UPDATE origins
                    SET archived_at = ?, updated_at = ?
                    WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id = ?
                    """,
                    (at, utc_now_iso(), source, account_id, origin_id, topic_id),
                )
                changed += max(cur.rowcount, 0)
                if archived:
                    cur = self._conn.execute(
                        """
                        UPDATE backup_policies
                        SET enabled = 0, updated_at = ?
                        WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id = ?
                        """,
                        (utc_now_iso(), source, account_id, origin_id, topic_id),
                    )
                    changed += max(cur.rowcount, 0)
            self._conn.commit()
        return changed

    def delete_origin(self, source: str, account_id: str, origin_id: int, topic_id: int = 0) -> int:
        deleted = 0
        with self._lock:
            for sql in (
                """
                DELETE FROM backup_policies
                WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id = ?
                """,
                """
                DELETE FROM capture_cursors
                WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id = ?
                """,
                """
                DELETE FROM origins
                WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id = ?
                """,
            ):
                cur = self._conn.execute(sql, (source, account_id, origin_id, topic_id))
                deleted += max(cur.rowcount, 0)
            if topic_id == 0:
                cur = self._conn.execute(
                    "DELETE FROM participants WHERE source = ? AND account_id = ? AND origin_id = ?",
                    (source, account_id, origin_id),
                )
                deleted += max(cur.rowcount, 0)
            self._conn.commit()
        return deleted

    def list_origins(self, account_id: str | None = None, include_archived: bool = False) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if account_id is not None:
            clauses.append("o.account_id = ?")
            params.append(account_id)
        if not include_archived:
            clauses.append("o.archived_at IS NULL")
            clauses.append("(o.topic_id = 0 OR parent.archived_at IS NULL)")
        return self._origins(clauses, params)

    def get_origin(self, source: str, account_id: str, origin_id: int, topic_id: int = 0) -> dict[str, Any] | None:
        items = self._origins(
            ["o.source = ?", "o.account_id = ?", "o.origin_id = ?", "o.topic_id = ?"],
            [source, account_id, origin_id, topic_id],
        )
        return items[0] if items else None

    def _origins(self, clauses: list[str], params: list[Any]) -> list[dict[str, Any]]:
        sql = """
            SELECT
              o.source, o.account_id, o.origin_id, o.topic_id, o.origin_type,
              o.parent_origin_id, o.title, o.username, o.is_forum,
              o.important, o.archived_at, o.last_message_at, o.discovered_at, o.updated_at, o.raw_json,
              parent.archived_at AS parent_archived_at,
              p.enabled AS backup_enabled,
              p.capture_text,
              p.capture_media_metadata,
              p.download_media,
              p.download_stickers,
              p.tags,
              p.updated_at AS policy_updated_at,
              pp.enabled AS parent_backup_enabled,
              pp.capture_text AS parent_capture_text,
              pp.capture_media_metadata AS parent_capture_media_metadata,
              pp.download_media AS parent_download_media,
              pp.download_stickers AS parent_download_stickers,
              pp.tags AS parent_tags,
              pp.updated_at AS parent_policy_updated_at
            FROM origins o
            LEFT JOIN origins parent
              ON parent.source = o.source
             AND parent.account_id = o.account_id
             AND parent.origin_id = o.origin_id
             AND parent.topic_id = 0
            LEFT JOIN backup_policies p
              ON p.source = o.source
             AND p.account_id = o.account_id
             AND p.origin_id = o.origin_id
             AND p.topic_id = o.topic_id
            LEFT JOIN backup_policies pp
              ON o.topic_id != 0
             AND pp.source = o.source
             AND pp.account_id = o.account_id
             AND pp.origin_id = o.origin_id
             AND pp.topic_id = 0
        """
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY o.account_id, o.origin_type, o.title, o.origin_id, o.topic_id"
        with self._lock:
            rows = self._conn.execute(sql, tuple(params)).fetchall()
        items = []
        for row in rows:
            data = _row_to_dict(
                row,
                json_fields={"raw_json"},
                bool_fields={
                    "is_forum",
                    "important",
                    "backup_enabled",
                    "capture_text",
                    "capture_media_metadata",
                    "download_media",
                    "download_stickers",
                    "parent_backup_enabled",
                    "parent_capture_text",
                    "parent_capture_media_metadata",
                    "parent_download_media",
                    "parent_download_stickers",
                },
            )
            parent_archived_at = data.pop("parent_archived_at", None)
            backup_enabled = data.pop("backup_enabled")
            if backup_enabled is None:
                self_policy: dict[str, Any] | None = None
                data.pop("capture_text", None)
                data.pop("capture_media_metadata", None)
                data.pop("download_media", None)
                data.pop("download_stickers", None)
                data.pop("tags", None)
                data.pop("policy_updated_at", None)
            else:
                self_policy = {
                    "enabled": backup_enabled,
                    "capture_text": data.pop("capture_text"),
                    "capture_media_metadata": data.pop("capture_media_metadata"),
                    "download_media": data.pop("download_media"),
                    "download_stickers": data.pop("download_stickers"),
                    "tags": data.pop("tags"),
                    "updated_at": data.pop("policy_updated_at"),
                }
            parent_backup_enabled = data.pop("parent_backup_enabled")
            if parent_backup_enabled is None:
                parent_policy: dict[str, Any] | None = None
                data.pop("parent_capture_text", None)
                data.pop("parent_capture_media_metadata", None)
                data.pop("parent_download_media", None)
                data.pop("parent_download_stickers", None)
                data.pop("parent_tags", None)
                data.pop("parent_policy_updated_at", None)
            else:
                parent_policy = {
                    "enabled": parent_backup_enabled,
                    "capture_text": data.pop("parent_capture_text"),
                    "capture_media_metadata": data.pop("parent_capture_media_metadata"),
                    "download_media": data.pop("parent_download_media"),
                    "download_stickers": data.pop("parent_download_stickers"),
                    "tags": data.pop("parent_tags"),
                    "updated_at": data.pop("parent_policy_updated_at"),
                }
            data["backup_policy"] = self_policy
            effective_policy, policy_source = resolve_effective_policy(
                self_policy,
                parent_policy,
                topic_id=int(data.get("topic_id") or 0),
                self_archived=data.get("archived_at") is not None,
                parent_archived=parent_archived_at is not None,
            )
            data["effective_backup_policy"] = effective_policy
            data["policy_source"] = policy_source
            items.append(data)
        return items

    def _resolve_effective_backup_policy_unlocked(
        self,
        source: str,
        account_id: str,
        origin_id: int,
        topic_id: int = 0,
    ) -> tuple[dict[str, Any], str]:
        tid = int(topic_id or 0)
        oid = int(origin_id)
        if tid:
            origin_rows = self._conn.execute(
                """
                SELECT topic_id, archived_at
                FROM origins
                WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id IN (0, ?)
                """,
                (source, account_id, oid, tid),
            ).fetchall()
            policy_rows = self._conn.execute(
                """
                SELECT topic_id, enabled, capture_text, capture_media_metadata,
                       download_media, download_stickers, tags, updated_at
                FROM backup_policies
                WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id IN (0, ?)
                """,
                (source, account_id, oid, tid),
            ).fetchall()
        else:
            origin_rows = self._conn.execute(
                """
                SELECT topic_id, archived_at
                FROM origins
                WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id = 0
                """,
                (source, account_id, oid),
            ).fetchall()
            policy_rows = self._conn.execute(
                """
                SELECT topic_id, enabled, capture_text, capture_media_metadata,
                       download_media, download_stickers, tags, updated_at
                FROM backup_policies
                WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id = 0
                """,
                (source, account_id, oid),
            ).fetchall()
        archived_by_topic = {int(row["topic_id"]): row["archived_at"] is not None for row in origin_rows}
        policy_by_topic: dict[int, dict[str, Any]] = {}
        for row in policy_rows:
            row_tid = int(row["topic_id"])
            policy_by_topic[row_tid] = {
                "enabled": bool(row["enabled"]),
                "capture_text": bool(row["capture_text"]),
                "capture_media_metadata": bool(row["capture_media_metadata"]),
                "download_media": bool(row["download_media"]),
                "download_stickers": bool(row["download_stickers"]),
                "tags": row["tags"],
                "updated_at": row["updated_at"],
            }
        return resolve_effective_policy(
            policy_by_topic.get(tid),
            policy_by_topic.get(0) if tid else None,
            topic_id=tid,
            self_archived=archived_by_topic.get(tid, False),
            parent_archived=archived_by_topic.get(0, False) if tid else False,
        )

    def resolve_effective_backup_policy_with_source(
        self,
        source: str,
        account_id: str,
        origin_id: int,
        topic_id: int = 0,
    ) -> tuple[dict[str, Any], str]:
        with self._lock:
            return self._resolve_effective_backup_policy_unlocked(
                source,
                account_id,
                origin_id,
                topic_id=topic_id,
            )

    def resolve_effective_backup_policy(
        self,
        source: str,
        account_id: str,
        origin_id: int,
        topic_id: int = 0,
    ) -> dict[str, Any]:
        policy, _policy_source = self.resolve_effective_backup_policy_with_source(
            source,
            account_id,
            origin_id,
            topic_id=topic_id,
        )
        return policy

    def set_origin_important(
        self,
        source: str,
        account_id: str,
        origin_id: int,
        topic_id: int = 0,
        important: bool = True,
    ) -> int:
        with self._lock:
            cur = self._conn.execute(
                """
                UPDATE origins
                SET important = ?, updated_at = ?
                WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id = ?
                """,
                (int(important), utc_now_iso(), source, account_id, origin_id, topic_id),
            )
            self._conn.commit()
            return max(cur.rowcount, 0)

    def set_backup_policy(self, policy: BackupPolicyRecord) -> None:
        now = policy.updated_at or utc_now_iso()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO backup_policies(
                  source, account_id, origin_id, topic_id, enabled,
                  capture_text, capture_media_metadata, download_media,
                  download_stickers, tags, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source, account_id, origin_id, topic_id) DO UPDATE SET
                  enabled = excluded.enabled,
                  capture_text = excluded.capture_text,
                  capture_media_metadata = excluded.capture_media_metadata,
                  download_media = excluded.download_media,
                  download_stickers = excluded.download_stickers,
                  tags = excluded.tags,
                  updated_at = excluded.updated_at
                """,
                (
                    policy.source,
                    policy.account_id,
                    policy.origin_id,
                    policy.topic_id,
                    int(policy.enabled),
                    int(policy.capture_text),
                    int(policy.capture_media_metadata),
                    int(policy.download_media),
                    int(policy.download_stickers),
                    policy.tags,
                    now,
                ),
            )
            self._conn.commit()

    def delete_backup_policy(self, source: str, account_id: str, origin_id: int, topic_id: int = 0) -> int:
        with self._lock:
            cur = self._conn.execute(
                """
                DELETE FROM backup_policies
                WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id = ?
                """,
                (source, account_id, origin_id, topic_id),
            )
            self._conn.commit()
            return max(cur.rowcount, 0)

    def list_backup_policies(self, account_id: str | None = None) -> list[dict[str, Any]]:
        sql = """
            SELECT source, account_id, origin_id, topic_id, enabled,
                   capture_text, capture_media_metadata, download_media,
                   download_stickers, tags, updated_at
            FROM backup_policies
        """
        params: tuple[Any, ...] = ()
        if account_id is not None:
            sql += " WHERE account_id = ?"
            params = (account_id,)
        sql += " ORDER BY account_id, origin_id, topic_id"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return [
            _row_to_dict(
                row,
                bool_fields={
                    "enabled",
                    "capture_text",
                    "capture_media_metadata",
                    "download_media",
                    "download_stickers",
                },
            )
            for row in rows
        ]

    def get_backup_policy(
        self,
        source: str,
        account_id: str,
        origin_id: int,
        topic_id: int = 0,
    ) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT source, account_id, origin_id, topic_id, enabled,
                       capture_text, capture_media_metadata, download_media,
                       download_stickers, tags, updated_at
                FROM backup_policies
                WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id = ?
                """,
                (source, account_id, origin_id, topic_id),
            ).fetchone()
        if row is None:
            return None
        return _row_to_dict(
            row,
            bool_fields={
                "enabled",
                "capture_text",
                "capture_media_metadata",
                "download_media",
                "download_stickers",
            },
        )

    def get_capture_cursor(
        self,
        source: str,
        account_id: str,
        origin_id: int,
        topic_id: int = 0,
    ) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT source, account_id, origin_id, topic_id, last_message_id,
                       history_scanned_through_id, observed_max_message_id,
                       last_message_at, last_backfill_at, backfill_head_message_id,
                       backfill_status, backfill_error, backfill_count, updated_at, raw_json
                FROM capture_cursors
                WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id = ?
                """,
                (source, account_id, origin_id, topic_id),
            ).fetchone()
        return _row_to_dict(row, json_fields={"raw_json"}) if row else None

    def _upsert_capture_cursor_unlocked(self, cursor: CaptureCursorRecord, now: str) -> None:
        observed_max_message_id = max(
            cursor.last_message_id,
            cursor.observed_max_message_id or 0,
        )
        history_scanned_through_id = cursor.history_scanned_through_id or 0
        self._conn.execute(
            """
            INSERT INTO capture_cursors(
              source, account_id, origin_id, topic_id, last_message_id,
              history_scanned_through_id, observed_max_message_id,
              last_message_at, last_backfill_at, backfill_head_message_id,
              backfill_status, backfill_error, backfill_count, updated_at, raw_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source, account_id, origin_id, topic_id) DO UPDATE SET
              last_message_id = MAX(
                capture_cursors.last_message_id,
                capture_cursors.observed_max_message_id,
                excluded.last_message_id,
                excluded.observed_max_message_id
              ),
              history_scanned_through_id = MAX(
                capture_cursors.history_scanned_through_id,
                excluded.history_scanned_through_id
              ),
              observed_max_message_id = MAX(
                capture_cursors.last_message_id,
                capture_cursors.observed_max_message_id,
                excluded.last_message_id,
                excluded.observed_max_message_id
              ),
              last_message_at = CASE
                WHEN excluded.last_message_at IS NULL THEN capture_cursors.last_message_at
                WHEN capture_cursors.last_message_at IS NULL
                  OR excluded.last_message_at > capture_cursors.last_message_at
                THEN excluded.last_message_at
                ELSE capture_cursors.last_message_at
              END,
              last_backfill_at = CASE
                WHEN excluded.last_backfill_at IS NULL THEN capture_cursors.last_backfill_at
                WHEN capture_cursors.last_backfill_at IS NULL
                  OR excluded.last_backfill_at > capture_cursors.last_backfill_at
                THEN excluded.last_backfill_at
                ELSE capture_cursors.last_backfill_at
              END,
              backfill_head_message_id = CASE
                WHEN excluded.backfill_head_message_id IS NULL
                THEN capture_cursors.backfill_head_message_id
                WHEN capture_cursors.backfill_head_message_id IS NULL
                  OR excluded.backfill_head_message_id > capture_cursors.backfill_head_message_id
                THEN excluded.backfill_head_message_id
                ELSE capture_cursors.backfill_head_message_id
              END,
              backfill_status = COALESCE(excluded.backfill_status, capture_cursors.backfill_status),
              backfill_error = COALESCE(excluded.backfill_error, capture_cursors.backfill_error),
              backfill_count = COALESCE(excluded.backfill_count, capture_cursors.backfill_count),
              updated_at = excluded.updated_at,
              raw_json = COALESCE(excluded.raw_json, capture_cursors.raw_json)
            """,
            (
                cursor.source,
                cursor.account_id,
                cursor.origin_id,
                cursor.topic_id,
                observed_max_message_id,
                history_scanned_through_id,
                observed_max_message_id,
                cursor.last_message_at,
                cursor.last_backfill_at,
                cursor.backfill_head_message_id,
                cursor.backfill_status,
                cursor.backfill_error,
                cursor.backfill_count,
                now,
                cursor.raw_json,
            ),
        )
        if cursor.last_message_at:
            self._conn.execute(
                """
                UPDATE origins
                SET last_message_at = CASE
                      WHEN last_message_at IS NULL OR last_message_at < ? THEN ?
                      ELSE last_message_at
                    END,
                    updated_at = ?
                WHERE source = ? AND account_id = ? AND origin_id = ? AND topic_id = ?
                """,
                (
                    cursor.last_message_at,
                    cursor.last_message_at,
                    now,
                    cursor.source,
                    cursor.account_id,
                    cursor.origin_id,
                    cursor.topic_id,
                ),
            )

    def upsert_capture_cursor(
        self,
        cursor: CaptureCursorRecord,
        *,
        expected_generation: int | None = None,
    ) -> bool:
        now = cursor.updated_at or utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is not None and not self._account_generation_matches_unlocked(
                    cursor.source,
                    cursor.account_id,
                    expected_generation,
                ):
                    self._conn.rollback()
                    return False
                self._upsert_capture_cursor_unlocked(cursor, now)
                self._conn.commit()
                return True
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def list_capture_cursors(self, account_id: str | None = None) -> list[dict[str, Any]]:
        sql = """
            SELECT c.source, c.account_id, c.origin_id, c.topic_id, c.last_message_id,
                   c.history_scanned_through_id, c.observed_max_message_id,
                   c.last_message_at, c.last_backfill_at, c.backfill_head_message_id,
                   c.backfill_status, c.backfill_error, c.backfill_count,
                   c.updated_at, c.raw_json,
                   o.title AS origin_title
            FROM capture_cursors c
            LEFT JOIN origins o
              ON o.source = c.source
             AND o.account_id = c.account_id
             AND o.origin_id = c.origin_id
             AND o.topic_id = c.topic_id
        """
        params: tuple[Any, ...] = ()
        if account_id is not None:
            sql += " WHERE c.account_id = ?"
            params = (account_id,)
        sql += " ORDER BY c.account_id, c.origin_id, c.topic_id"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return [_row_to_dict(row, json_fields={"raw_json"}) for row in rows]

    def upsert_participant(self, participant: ParticipantRecord) -> None:
        now = participant.updated_at or utc_now_iso()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO participants(
                  source, account_id, origin_id, user_id, username, display_name,
                  is_bot, role, last_seen_at, updated_at, raw_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source, account_id, origin_id, user_id) DO UPDATE SET
                  username = excluded.username,
                  display_name = excluded.display_name,
                  is_bot = excluded.is_bot,
                  role = excluded.role,
                  last_seen_at = excluded.last_seen_at,
                  updated_at = excluded.updated_at,
                  raw_json = excluded.raw_json
                """,
                (
                    participant.source,
                    participant.account_id,
                    participant.origin_id,
                    participant.user_id,
                    participant.username,
                    participant.display_name,
                    int(participant.is_bot),
                    participant.role,
                    participant.last_seen_at,
                    now,
                    participant.raw_json,
                ),
            )
            self._conn.commit()

    def delete_participant(self, source: str, account_id: str, origin_id: int, user_id: int) -> int:
        with self._lock:
            cur = self._conn.execute(
                """
                DELETE FROM participants
                WHERE source = ? AND account_id = ? AND origin_id = ? AND user_id = ?
                """,
                (source, account_id, origin_id, user_id),
            )
            self._conn.commit()
            return max(cur.rowcount, 0)

    def get_participant(self, source: str, account_id: str, origin_id: int, user_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT source, account_id, origin_id, user_id, username, display_name,
                       is_bot, role, last_seen_at, updated_at, raw_json
                FROM participants
                WHERE source = ? AND account_id = ? AND origin_id = ? AND user_id = ?
                """,
                (source, account_id, origin_id, user_id),
            ).fetchone()
        if row is None:
            return None
        return _row_to_dict(row, json_fields={"raw_json"}, bool_fields={"is_bot"})

    def list_participants(self, account_id: str | None = None, origin_id: int | None = None) -> list[dict[str, Any]]:
        sql = """
            SELECT source, account_id, origin_id, user_id, username, display_name,
                   is_bot, role, last_seen_at, updated_at, raw_json
            FROM participants
        """
        clauses: list[str] = []
        params: list[Any] = []
        if account_id is not None:
            clauses.append("account_id = ?")
            params.append(account_id)
        if origin_id is not None:
            clauses.append("origin_id = ?")
            params.append(origin_id)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY account_id, origin_id, display_name, user_id"
        with self._lock:
            rows = self._conn.execute(sql, tuple(params)).fetchall()
        return [
            _row_to_dict(row, json_fields={"raw_json"}, bool_fields={"is_bot"})
            for row in rows
        ]


def default_disabled_backup_policy() -> dict[str, Any]:
    return {
        "enabled": False,
        "capture_text": True,
        "capture_media_metadata": True,
        "download_media": False,
        "download_stickers": False,
        "tags": None,
        "updated_at": None,
    }


def resolve_effective_policy(
    self_policy: dict[str, Any] | None,
    parent_policy: dict[str, Any] | None,
    *,
    topic_id: int,
    self_archived: bool,
    parent_archived: bool,
) -> tuple[dict[str, Any], str]:
    """Resolve one canonical effective backup policy across ingest, daily, MCP, and management API."""
    if self_archived or (topic_id != 0 and parent_archived):
        return (default_disabled_backup_policy(), "archived")
    if self_policy is not None:
        return (dict(self_policy), "self")
    if topic_id != 0 and parent_policy is not None:
        return (dict(parent_policy), "parent")
    return (default_disabled_backup_policy(), "none")
