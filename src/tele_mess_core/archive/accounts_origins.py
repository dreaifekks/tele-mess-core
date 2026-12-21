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


class AccountsOriginsMixin:
    """Account auth/generation fencing, chats, users, origins, backup policies, cursors, and participants."""

    def _upsert_account_unlocked(self, account: AccountRecord, now: str) -> None:
        self._conn.execute(
            """
            INSERT INTO accounts(source, account_id, display_name, kind, updated_at, raw_json)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(source, account_id) DO UPDATE SET
              display_name = excluded.display_name,
              kind = excluded.kind,
              updated_at = excluded.updated_at,
              raw_json = excluded.raw_json
            """,
            (account.source, account.account_id, account.display_name, account.kind, now, account.raw_json),
        )

    def upsert_account(self, account: AccountRecord) -> None:
        now = account.updated_at or utc_now_iso()
        seq_key = f"auth_state_seq:{account.source}:{account.account_id}"
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT value FROM meta WHERE key = ?",
                    (seq_key,),
                ).fetchone()
                existing_seq, existing_owner, _existing_epoch, existing_gen, existing_revoked, existing_active = (
                    _parse_auth_state_meta(row["value"] if row is not None else None)
                )
                if existing_owner == "__deleted__":
                    self._conn.execute(
                        """
                        INSERT INTO meta(key, value) VALUES (?, ?)
                        ON CONFLICT(key) DO UPDATE SET value = excluded.value
                        """,
                        (
                            seq_key,
                            _encode_auth_state_meta(
                                seq=existing_seq + 1,
                                owner="",
                                epoch=0,
                                generation=existing_gen,
                                revoked_owners=existing_revoked,
                                active_owners=existing_active,
                            ),
                        ),
                    )
                self._upsert_account_unlocked(account, now)
                self._conn.commit()
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def get_auth_state_seq(self, source: str, account_id: str) -> int:
        seq_key = f"auth_state_seq:{source}:{account_id}"
        seq, _owner, _epoch, _gen, _revoked, _active = _parse_auth_state_meta(self.get_meta(seq_key))
        return seq

    def get_account_generation(self, source: str, account_id: str) -> int:
        seq_key = f"auth_state_seq:{source}:{account_id}"
        _seq, _owner, _epoch, gen, _revoked, _active = _parse_auth_state_meta(self.get_meta(seq_key))
        return gen

    def _account_generation_matches_unlocked(
        self,
        source: str,
        account_id: str,
        expected_generation: int,
    ) -> bool:
        seq_key = f"auth_state_seq:{source}:{account_id}"
        row = self._conn.execute("SELECT value FROM meta WHERE key = ?", (seq_key,)).fetchone()
        _seq, owner, _epoch, gen, _revoked, _active = _parse_auth_state_meta(
            row["value"] if row is not None else None
        )
        return owner != "__deleted__" and gen == int(expected_generation)

    def account_generation_matches(
        self,
        source: str,
        account_id: str,
        *,
        expected_generation: int,
    ) -> bool:
        with self._lock:
            return self._account_generation_matches_unlocked(source, account_id, expected_generation)

    def upsert_account_auth(
        self,
        auth: AccountAuthRecord,
        *,
        expected_seq: int | None = None,
        owner_id: str | None = None,
        owner_epoch: int | None = None,
        expected_generation: int | None = None,
        extra_meta: dict[str, str] | None = None,
        account_record: AccountRecord | None = None,
    ) -> bool:
        now = auth.updated_at or utc_now_iso()
        seq_key = f"auth_state_seq:{auth.source}:{auth.account_id}"
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT value FROM meta WHERE key = ?",
                    (seq_key,),
                ).fetchone()
                existing_seq, existing_owner, existing_epoch, existing_gen, existing_revoked, existing_active = (
                    _parse_auth_state_meta(row["value"] if row is not None else None)
                )
                if owner_id is not None and (
                    existing_owner == "__deleted__" or owner_id in existing_revoked
                ):
                    self._conn.rollback()
                    return False
                if expected_generation is not None and int(expected_generation) != existing_gen:
                    self._conn.rollback()
                    return False
                if expected_seq is not None:
                    same_owner_newer = (
                        owner_id is not None
                        and existing_owner == owner_id
                        and owner_epoch is not None
                        and int(owner_epoch) > existing_epoch
                    )
                    if existing_seq != int(expected_seq) and not same_owner_newer:
                        self._conn.rollback()
                        return False
                elif (
                    owner_id is not None
                    and owner_epoch is not None
                    and existing_owner == owner_id
                    and int(owner_epoch) <= existing_epoch
                ):
                    self._conn.rollback()
                    return False
                target_seq = existing_seq + 1
                active_owners = list(existing_active)
                if owner_id:
                    if owner_id in active_owners:
                        active_owners.remove(owner_id)
                    active_owners.append(owner_id)
                meta_value = _encode_auth_state_meta(
                    seq=target_seq,
                    owner=owner_id or "",
                    epoch=int(owner_epoch) if owner_epoch is not None else 0,
                    generation=existing_gen,
                    revoked_owners=existing_revoked,
                    active_owners=active_owners,
                )
                self._conn.execute(
                    """
                    INSERT INTO meta(key, value) VALUES (?, ?)
                    ON CONFLICT(key) DO UPDATE SET value = excluded.value
                    """,
                    (seq_key, meta_value),
                )
                if extra_meta:
                    for key, value in extra_meta.items():
                        self._conn.execute(
                            """
                            INSERT INTO meta(key, value) VALUES (?, ?)
                            ON CONFLICT(key) DO UPDATE SET value = excluded.value
                            """,
                            (str(key), str(value)),
                        )
                self._conn.execute(
                    """
                    INSERT INTO account_auth(
                      source, account_id, auth_state, phone, session_name, session_dir,
                      last_error, updated_at, raw_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(source, account_id) DO UPDATE SET
                      auth_state = excluded.auth_state,
                      phone = excluded.phone,
                      session_name = excluded.session_name,
                      session_dir = excluded.session_dir,
                      last_error = excluded.last_error,
                      updated_at = excluded.updated_at,
                      raw_json = excluded.raw_json
                    """,
                    (
                        auth.source,
                        auth.account_id,
                        auth.auth_state,
                        auth.phone,
                        auth.session_name,
                        auth.session_dir,
                        auth.last_error,
                        now,
                        auth.raw_json,
                    ),
                )
                if account_record is not None:
                    self._upsert_account_unlocked(account_record, account_record.updated_at or now)
                self._conn.commit()
                return True
            except Exception:
                self._conn.rollback()
                raise

    def delete_management_account(self, source: str, account_id: str) -> int:
        deleted = 0
        deleted_job_ids: set[str] = set()
        seq_key = f"auth_state_seq:{source}:{account_id}"
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = utc_now_iso()
                seq_row = self._conn.execute(
                    "SELECT value FROM meta WHERE key = ?",
                    (seq_key,),
                ).fetchone()
                existing_seq, existing_owner, _existing_epoch, existing_gen, existing_revoked, existing_active = (
                    _parse_auth_state_meta(seq_row["value"] if seq_row is not None else None)
                )
                revoked = list(existing_revoked)
                for candidate in (*existing_active, existing_owner):
                    if candidate and candidate != "__deleted__":
                        if candidate in revoked:
                            revoked.remove(candidate)
                        revoked.append(candidate)
                if len(revoked) > 64:
                    revoked = revoked[-64:]
                self._conn.execute(
                    """
                    INSERT INTO meta(key, value) VALUES (?, ?)
                    ON CONFLICT(key) DO UPDATE SET value = excluded.value
                    """,
                    (
                        seq_key,
                        _encode_auth_state_meta(
                            seq=existing_seq + 1,
                            owner="__deleted__",
                            epoch=0,
                            generation=existing_gen + 1,
                            revoked_owners=revoked,
                            active_owners=(),
                        ),
                    ),
                )
                deleted_job_ids = {
                    str(row["job_id"])
                    for row in self._conn.execute(
                        "SELECT job_id FROM media_download_jobs WHERE source = ? AND account_id = ?",
                        (source, account_id),
                    ).fetchall()
                }
                pending_rows = self._conn.execute(
                    """
                    SELECT job_id, status, claim_token, pending_file_path
                    FROM media_download_jobs
                    WHERE source = ? AND account_id = ?
                      AND pending_file_path IS NOT NULL
                    """,
                    (source, account_id),
                ).fetchall()
                post_commit_account_jobs: list[tuple[str, int]] = []
                for row in pending_rows:
                    remaining = self._filter_unreferenced_pending_paths_unlocked(row["pending_file_path"])
                    if remaining is None:
                        self._conn.execute(
                            "UPDATE media_download_jobs SET pending_file_path = NULL WHERE job_id = ?",
                            (row["job_id"],),
                        )
                    else:
                        next_tok = int(row["claim_token"]) + (1 if str(row["status"]) == "downloading" else 0)
                        self._conn.execute(
                            """
                            UPDATE media_download_jobs
                            SET status = 'canceled',
                                replace_existing = 0,
                                claim_token = ?,
                                pending_file_path = ?,
                                next_attempt_at = NULL,
                                last_error = 'account deleted with pending file cleanup',
                                error_code = 'account_deleted',
                                updated_at = ?,
                                completed_at = COALESCE(completed_at, ?)
                            WHERE job_id = ?
                            """,
                            (next_tok, remaining, now, now, row["job_id"]),
                        )
                        post_commit_account_jobs.append((str(row["job_id"]), next_tok))
                for sql in (
                    "DELETE FROM account_auth WHERE source = ? AND account_id = ?",
                    "DELETE FROM origins WHERE source = ? AND account_id = ?",
                    "DELETE FROM backup_policies WHERE source = ? AND account_id = ?",
                    "DELETE FROM participants WHERE source = ? AND account_id = ?",
                    "DELETE FROM capture_cursors WHERE source = ? AND account_id = ?",
                    "DELETE FROM media_download_jobs WHERE source = ? AND account_id = ? AND pending_file_path IS NULL",
                    "DELETE FROM operation_events WHERE source = ? AND account_id = ?",
                    "DELETE FROM accounts WHERE source = ? AND account_id = ?",
                ):
                    cur = self._conn.execute(sql, (source, account_id))
                    deleted += max(cur.rowcount, 0)
                self._conn.commit()
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise
        for jid, tok in post_commit_account_jobs:
            cleared, _unlinked = self.cleanup_media_download_pending_path(
                jid,
                expected_claim_token=tok,
                require_downloading=False,
            )
            if cleared:
                deleted += 1
        if source == SOURCE_TELEGRAM:
            self.cleanup_orphan_media_staging_dirs(
                account_id=account_id,
                source=source,
                stale_seconds=0.0,
                include_deleted_accounts=False,
                allow_fencing_downloading=False,
            )
        elif deleted_job_ids:
            self.cleanup_orphan_media_staging_dirs(
                account_id=account_id,
                source=source,
                stale_seconds=0.0,
                include_deleted_accounts=False,
                allow_fencing_downloading=False,
                only_job_ids=deleted_job_ids,
            )
        return deleted

    def list_management_accounts(self) -> list[dict[str, Any]]:
        return self._management_accounts("", ())

    def get_management_account(self, source: str, account_id: str) -> dict[str, Any] | None:
        items = self._management_accounts("WHERE source = ? AND account_id = ?", (source, account_id))
        return items[0] if items else None

    def _management_accounts(self, where: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
        with self._lock:
            account_rows = self._conn.execute(
                f"""
                SELECT source, account_id, display_name, kind, updated_at, raw_json
                FROM accounts
                {where}
                ORDER BY source, account_id
                """,
                params,
            ).fetchall()
            auth_rows = self._conn.execute(
                f"""
                SELECT source, account_id, auth_state, phone, session_name, session_dir,
                       last_error, updated_at AS auth_updated_at, raw_json AS auth_raw_json
                FROM account_auth
                {where}
                ORDER BY source, account_id
                """,
                params,
            ).fetchall()

        items: dict[tuple[str, str], dict[str, Any]] = {}
        for row in account_rows:
            data = _row_to_dict(row, json_fields={"raw_json"})
            data.update(
                {
                    "auth_state": "unknown",
                    "phone": None,
                    "session_name": None,
                    "session_dir": None,
                    "last_error": None,
                    "auth_updated_at": None,
                    "auth_raw_json": None,
                }
            )
            items[(data["source"], data["account_id"])] = data
        for row in auth_rows:
            data = _row_to_dict(row, json_fields={"auth_raw_json"})
            key = (data["source"], data["account_id"])
            item = items.setdefault(
                key,
                {
                    "source": data["source"],
                    "account_id": data["account_id"],
                    "display_name": data["account_id"],
                    "kind": None,
                    "updated_at": data["auth_updated_at"],
                    "raw_json": None,
                },
            )
            item.update(
                {
                    "auth_state": data["auth_state"],
                    "phone": data["phone"],
                    "session_name": data["session_name"],
                    "session_dir": data["session_dir"],
                    "last_error": data["last_error"],
                    "auth_updated_at": data["auth_updated_at"],
                    "auth_raw_json": data["auth_raw_json"],
                }
            )
        return sorted(items.values(), key=lambda item: (item["source"], item["account_id"]))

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


def _parse_auth_state_meta(
    raw: str | None,
) -> tuple[int, str, int, int, tuple[str, ...], tuple[str, ...]]:
    if raw is None:
        return (0, "", 0, 0, (), ())
    text = str(raw).strip()
    if not text:
        return (0, "", 0, 0, (), ())
    if text.isdigit():
        return (int(text), "", 0, 0, (), ())
    try:
        parsed = json.loads(text)
    except Exception:
        return (0, "", 0, 0, (), ())
    if isinstance(parsed, dict):
        seq = int(parsed.get("seq") or 0)
        owner = str(parsed.get("owner") or "")
        epoch = int(parsed.get("epoch") or 0)
        generation = int(parsed.get("gen") or 0)
        revoked_raw = parsed.get("revoked_owners")
        revoked: tuple[str, ...] = (
            tuple(str(item) for item in revoked_raw if isinstance(item, str) and item)
            if isinstance(revoked_raw, list)
            else ()
        )
        active_raw = parsed.get("active_owners")
        active: tuple[str, ...] = (
            tuple(str(item) for item in active_raw if isinstance(item, str) and item)
            if isinstance(active_raw, list)
            else ()
        )
        return (seq, owner, epoch, generation, revoked, active)
    return (0, "", 0, 0, (), ())


def _encode_auth_state_meta(
    *,
    seq: int,
    owner: str,
    epoch: int,
    generation: int,
    revoked_owners: Iterable[str],
    active_owners: Iterable[str] = (),
) -> str:
    payload: dict[str, Any] = {
        "seq": int(seq),
        "owner": owner,
        "epoch": int(epoch),
        "gen": int(generation),
    }
    revoked_list = [str(item) for item in revoked_owners if item]
    if revoked_list:
        payload["revoked_owners"] = revoked_list[-64:]
    active_list = [str(item) for item in active_owners if item]
    if active_list:
        payload["active_owners"] = active_list[-64:]
    return json.dumps(payload, separators=(",", ":"))
