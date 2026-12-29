from __future__ import annotations

from datetime import datetime, timedelta, timezone as dt_timezone
import os
from pathlib import Path
import sqlite3
from typing import (
    Any,
    Callable,
)
import uuid

try:
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]

from tele_mess_core.models import (
    MediaFileRecord,
    SOURCE_TELEGRAM,
    utc_now_iso,
)
from tele_mess_core.archive.base import _row_to_dict
from tele_mess_core.archive.media_cleanup import (
    _encode_pending_paths,
    _parse_pending_paths,
)


class MediaQueueJobsMixin:
    """Media file records, enqueue/invalidation, claiming, and heartbeat lifecycle."""

    def _upsert_media_file_row_unlocked(self, media_file: MediaFileRecord) -> None:
        downloaded_at = media_file.downloaded_at or utc_now_iso()
        self._conn.execute(
            """
            INSERT INTO media_files(
              source, account_id, chat_id, message_id, file_index, file_path,
              media_kind, mime_type, file_size, downloaded_at, raw_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source, account_id, chat_id, message_id, file_index) DO UPDATE SET
              file_path = excluded.file_path,
              media_kind = excluded.media_kind,
              mime_type = excluded.mime_type,
              file_size = excluded.file_size,
              downloaded_at = excluded.downloaded_at,
              raw_json = excluded.raw_json
            """,
            (
                media_file.source,
                media_file.account_id,
                media_file.chat_id,
                media_file.message_id,
                media_file.file_index,
                media_file.file_path,
                media_file.media_kind,
                media_file.mime_type,
                media_file.file_size,
                downloaded_at,
                media_file.raw_json,
            ),
        )

    def upsert_media_file(self, media_file: MediaFileRecord) -> None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._upsert_media_file_row_unlocked(media_file)
                self._conn.commit()
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def upsert_media_file_if_policy_allows(
        self,
        *,
        source: str,
        account_id: str,
        chat_id: int,
        topic_id: int = 0,
        is_sticker_like: bool = False,
        prepare_media: Callable[[], MediaFileRecord],
        rollback_media: Callable[[MediaFileRecord], None] | None = None,
    ) -> MediaFileRecord | None:
        """Atomically verify effective media policy, publish staged media, and insert media_files in one transaction."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            published: MediaFileRecord | None = None
            try:
                effective_policy, _policy_source = self._resolve_effective_backup_policy_unlocked(
                    source,
                    account_id,
                    chat_id,
                    topic_id=int(topic_id or 0),
                )
                allowed = bool(effective_policy.get("enabled")) and bool(
                    effective_policy.get("download_stickers" if is_sticker_like else "download_media")
                )
                if not allowed:
                    self._conn.rollback()
                    return None
                published = prepare_media()
                self._upsert_media_file_row_unlocked(published)
                self._conn.commit()
                return published
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                if published is not None and rollback_media is not None:
                    try:
                        rollback_media(published)
                    except OSError:
                        pass
                raise

    def _cancel_pending_media_jobs_for_message_unlocked(
        self,
        *,
        source: str,
        account_id: str,
        chat_id: int,
        message_id: int,
        reason: str,
        now: str,
    ) -> list[tuple[str, int]]:
        rows = self._conn.execute(
            """
            SELECT job_id, status, claim_token, pending_file_path
            FROM media_download_jobs
            WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?
              AND status IN ('pending', 'retry', 'downloading')
            """,
            (source, account_id, chat_id, message_id),
        ).fetchall()
        cleanups: list[tuple[str, int]] = []
        for row in rows:
            status = str(row["status"])
            new_token = int(row["claim_token"]) + (1 if status == "downloading" else 0)
            remaining_pending = self._filter_unreferenced_pending_paths_unlocked(row["pending_file_path"])
            self._conn.execute(
                """
                UPDATE media_download_jobs
                SET status = 'canceled',
                    claim_token = ?,
                    replace_existing = 0,
                    pending_file_path = ?,
                    next_attempt_at = NULL,
                    last_error = ?,
                    error_code = ?,
                    updated_at = ?,
                    completed_at = ?
                WHERE job_id = ?
                """,
                (new_token, remaining_pending, reason, reason, now, now, row["job_id"]),
            )
            if remaining_pending is not None:
                cleanups.append((str(row["job_id"]), new_token))
        return cleanups

    def _supersede_message_media_files_unlocked(
        self,
        *,
        source: str,
        account_id: str,
        chat_id: int,
        message_id: int,
        existing_pending_path: str | None = None,
    ) -> tuple[str | None, int]:
        """Transactionally remove message media_files rows and record paths for post-commit unlinking."""
        candidates: list[str] = []
        seen: set[str] = set()
        for p in _parse_pending_paths(existing_pending_path):
            if p not in seen:
                seen.add(p)
                candidates.append(p)
        old_rows = self._conn.execute(
            """
            SELECT file_path FROM media_files
            WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?
            ORDER BY file_index ASC
            """,
            (source, account_id, chat_id, message_id),
        ).fetchall()
        deleted_count = 0
        if old_rows:
            cur = self._conn.execute(
                """
                DELETE FROM media_files
                WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?
                """,
                (source, account_id, chat_id, message_id),
            )
            deleted_count = max(cur.rowcount, 0)
            for row in old_rows:
                candidate = str(row["file_path"] or "")
                if candidate and candidate not in seen:
                    seen.add(candidate)
                    candidates.append(candidate)
        unreferenced = [c for c in candidates if not self._media_file_path_referenced_unlocked(c)]
        return _encode_pending_paths(unreferenced), deleted_count

    def _invalidate_media_jobs_on_edit_unlocked(
        self,
        *,
        source: str,
        account_id: str,
        chat_id: int,
        message_id: int,
        reason: str,
        supersede_existing_media: bool = False,
        now: str,
    ) -> tuple[str, int] | None:
        existing_job = self._conn.execute(
            """
            SELECT job_id, status, claim_token, pending_file_path
            FROM media_download_jobs
            WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?
            """,
            (source, account_id, chat_id, message_id),
        ).fetchone()
        pending_path = str(existing_job["pending_file_path"]) if (existing_job and existing_job["pending_file_path"]) else None
        if supersede_existing_media:
            pending_path, _deleted_media = self._supersede_message_media_files_unlocked(
                source=source,
                account_id=account_id,
                chat_id=chat_id,
                message_id=message_id,
                existing_pending_path=pending_path,
            )
        if existing_job is None:
            if pending_path is not None:
                job_id = f"mdj_{uuid.uuid4().hex[:12]}"
                self._conn.execute(
                    """
                    INSERT INTO media_download_jobs(
                      job_id, source, account_id, chat_id, message_id, topic_id, media_kind,
                      is_sticker_like, replace_existing, target_edited_at, pending_file_path,
                      status, attempts, max_attempts, claim_token,
                      next_attempt_at, last_error, error_code, created_at, updated_at, completed_at
                    )
                    VALUES (?, ?, ?, ?, ?, 0, NULL, 0, 0, NULL, ?, 'canceled', 0, 1, 0, NULL, ?, ?, ?, ?, ?)
                    """,
                    (job_id, source, account_id, int(chat_id), int(message_id), pending_path, reason, reason, now, now, now),
                )
                return (job_id, 0)
            return None
        status = str(existing_job["status"])
        new_token = int(existing_job["claim_token"]) + (1 if status == "downloading" else 0)
        if status in ("pending", "retry", "downloading") or supersede_existing_media:
            self._conn.execute(
                """
                UPDATE media_download_jobs
                SET status = 'canceled',
                    claim_token = ?,
                    replace_existing = 0,
                    pending_file_path = ?,
                    next_attempt_at = NULL,
                    last_error = ?,
                    error_code = ?,
                    updated_at = ?,
                    completed_at = ?
                WHERE job_id = ?
                """,
                (new_token, pending_path, reason, reason, now, now, existing_job["job_id"]),
            )
            if pending_path is not None:
                return (str(existing_job["job_id"]), new_token)
        return None

    def _record_skipped_media_job_unlocked(
        self,
        *,
        source: str,
        account_id: str,
        chat_id: int,
        message_id: int,
        topic_id: int,
        media_kind: str | None,
        is_sticker_like: bool,
        max_attempts: int,
        target_edited_at: str | None,
        reason: str,
        supersede_existing_media: bool,
        now: str,
    ) -> tuple[str, int] | None:
        existing_job = self._conn.execute(
            """
            SELECT job_id, status, claim_token, pending_file_path
            FROM media_download_jobs
            WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?
            """,
            (source, account_id, chat_id, message_id),
        ).fetchone()
        if not supersede_existing_media:
            existing_file = self._conn.execute(
                """
                SELECT 1 FROM media_files
                WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?
                LIMIT 1
                """,
                (source, account_id, chat_id, message_id),
            ).fetchone()
            if existing_file is not None:
                if existing_job is None or str(existing_job["status"]) not in ("pending", "retry", "downloading"):
                    return None
                new_token = int(existing_job["claim_token"]) + (1 if str(existing_job["status"]) == "downloading" else 0)
                remaining_pending = self._filter_unreferenced_pending_paths_unlocked(existing_job["pending_file_path"])
                self._conn.execute(
                    """
                    UPDATE media_download_jobs
                    SET status = 'canceled',
                        replace_existing = 0,
                        pending_file_path = ?,
                        claim_token = ?,
                        next_attempt_at = NULL,
                        last_error = ?,
                        error_code = ?,
                        updated_at = ?,
                        completed_at = ?
                    WHERE job_id = ?
                    """,
                    (remaining_pending, new_token, reason, reason, now, now, existing_job["job_id"]),
                )
                return (str(existing_job["job_id"]), new_token) if remaining_pending is not None else None
        pending_path = str(existing_job["pending_file_path"]) if (existing_job and existing_job["pending_file_path"]) else None
        if supersede_existing_media:
            pending_path, _deleted_media = self._supersede_message_media_files_unlocked(
                source=source,
                account_id=account_id,
                chat_id=chat_id,
                message_id=message_id,
                existing_pending_path=pending_path,
            )
        sticker_flag = 1 if is_sticker_like else 0
        attempts_limit = max(1, int(max_attempts))
        if existing_job is not None:
            new_token = int(existing_job["claim_token"]) + (1 if str(existing_job["status"]) == "downloading" else 0)
            self._conn.execute(
                """
                UPDATE media_download_jobs
                SET topic_id = ?,
                    media_kind = ?,
                    is_sticker_like = ?,
                    replace_existing = 0,
                    target_edited_at = ?,
                    pending_file_path = ?,
                    status = 'canceled',
                    max_attempts = ?,
                    claim_token = ?,
                    next_attempt_at = NULL,
                    last_error = ?,
                    error_code = ?,
                    updated_at = ?,
                    completed_at = ?
                WHERE job_id = ?
                """,
                (
                    int(topic_id or 0),
                    media_kind,
                    sticker_flag,
                    target_edited_at,
                    pending_path,
                    attempts_limit,
                    new_token,
                    reason,
                    reason,
                    now,
                    now,
                    existing_job["job_id"],
                ),
            )
            return (str(existing_job["job_id"]), new_token) if pending_path is not None else None
        job_id = f"mdj_{uuid.uuid4().hex[:12]}"
        self._conn.execute(
            """
            INSERT INTO media_download_jobs(
              job_id, source, account_id, chat_id, message_id, topic_id, media_kind,
              is_sticker_like, replace_existing, target_edited_at, pending_file_path,
              status, attempts, max_attempts, claim_token,
              next_attempt_at, last_error, error_code, created_at, updated_at, completed_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, 'canceled', 0, ?, 0, NULL, ?, ?, ?, ?, ?)
            """,
            (
                job_id,
                source,
                account_id,
                int(chat_id),
                int(message_id),
                int(topic_id or 0),
                media_kind,
                sticker_flag,
                target_edited_at,
                pending_path,
                attempts_limit,
                reason,
                reason,
                now,
                now,
                now,
            ),
        )
        return (job_id, 0) if pending_path is not None else None

    def _media_file_path_referenced_unlocked(self, file_path: str) -> bool:
        if not file_path:
            return False
        expanded = Path(file_path).expanduser()
        resolved = expanded.resolve()
        candidates: list[str] = []
        seen: set[str] = set()

        def _add(candidate: str) -> None:
            if candidate and candidate not in seen:
                seen.add(candidate)
                candidates.append(candidate)

        _add(file_path)
        _add(str(expanded))
        _add(str(resolved))

        if not self._is_memory:
            db_parent_raw = self.database_path.expanduser().parent
            db_parent_abs = Path(os.path.abspath(str(db_parent_raw)))
            db_parent_resolved = self.database_path.expanduser().resolve().parent
            try:
                rel_to_db = resolved.relative_to(db_parent_resolved)
            except ValueError:
                rel_to_db = None
            if rel_to_db is not None:
                for base in (db_parent_raw, db_parent_abs, db_parent_resolved):
                    _add(str(base / rel_to_db))

            media_raw = db_parent_raw / "media"
            media_abs = db_parent_abs / "media"
            media_under_resolved = db_parent_resolved / "media"
            for resolved_media_root in dict.fromkeys(
                (media_raw.resolve(), media_under_resolved.resolve())
            ):
                try:
                    rel_to_media = resolved.relative_to(resolved_media_root)
                except ValueError:
                    continue
                for base in (media_raw, media_abs, media_under_resolved):
                    _add(str(base / rel_to_media))

        placeholders = ", ".join("?" for _ in candidates)
        row = self._conn.execute(
            f"SELECT 1 FROM media_files WHERE file_path IN ({placeholders}) LIMIT 1",
            tuple(candidates),
        ).fetchone()
        if row is not None:
            return True

        if resolved.name:
            escaped_name = (
                resolved.name.replace("\\", "\\\\")
                .replace("%", "\\%")
                .replace("_", "\\_")
            )
            rows = self._conn.execute(
                """
                SELECT file_path
                FROM media_files
                WHERE file_path LIKE ? ESCAPE '\\'
                   OR file_path LIKE ? ESCAPE '\\'
                   OR file_path LIKE ? ESCAPE '\\'
                """,
                (escaped_name, f"%/{escaped_name}", f"%\\\\{escaped_name}"),
            ).fetchall()
            for candidate_row in rows:
                stored_path = candidate_row[0]
                if not stored_path:
                    continue
                try:
                    if Path(str(stored_path)).expanduser().resolve() == resolved:
                        return True
                except (OSError, RuntimeError):
                    continue
        return False

    def _enqueue_media_download_job_unlocked(
        self,
        *,
        source: str,
        account_id: str,
        chat_id: int,
        message_id: int,
        topic_id: int = 0,
        media_kind: str | None = None,
        is_sticker_like: bool = False,
        max_attempts: int = 8,
        requeue_failed: bool = False,
        replace_existing: bool = False,
        target_edited_at: str | None = None,
        now: str | None = None,
    ) -> dict[str, Any] | None:
        if not replace_existing:
            existing_file = self._conn.execute(
                """
                SELECT 1 FROM media_files
                WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?
                LIMIT 1
                """,
                (source, account_id, chat_id, message_id),
            ).fetchone()
            if existing_file is not None:
                return None
        deleted_msg = self._conn.execute(
            """
            SELECT 1 FROM messages
            WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?
              AND deleted_at IS NOT NULL
            LIMIT 1
            """,
            (source, account_id, chat_id, message_id),
        ).fetchone()
        if deleted_msg is not None:
            return None
        ts = now or utc_now_iso()
        attempts_limit = max(1, int(max_attempts))
        sticker_flag = 1 if is_sticker_like else 0
        replace_flag = 1 if replace_existing else 0
        existing = self._conn.execute(
            """
            SELECT * FROM media_download_jobs
            WHERE source = ? AND account_id = ? AND chat_id = ? AND message_id = ?
            """,
            (source, account_id, chat_id, message_id),
        ).fetchone()
        if existing is not None:
            status = str(existing["status"])
            if replace_existing:
                # An edited attachment invalidates any completed/failed/in-flight attempt for an older version.
                self._conn.execute(
                    """
                    UPDATE media_download_jobs
                    SET topic_id = ?,
                        media_kind = ?,
                        is_sticker_like = ?,
                        replace_existing = 1,
                        target_edited_at = ?,
                        status = 'pending',
                        attempts = 0,
                        max_attempts = ?,
                        claim_token = CASE WHEN status = 'downloading' THEN claim_token + 1 ELSE claim_token END,
                        next_attempt_at = NULL,
                        last_error = NULL,
                        error_code = NULL,
                        updated_at = ?,
                        completed_at = NULL
                    WHERE job_id = ?
                    """,
                    (
                        int(topic_id or 0),
                        media_kind,
                        sticker_flag,
                        target_edited_at,
                        attempts_limit,
                        ts,
                        existing["job_id"],
                    ),
                )
                refreshed = self._conn.execute(
                    "SELECT * FROM media_download_jobs WHERE job_id = ?",
                    (existing["job_id"],),
                ).fetchone()
                return _row_to_dict(refreshed, bool_fields={"is_sticker_like", "replace_existing"}) if refreshed else None
            if status in ("pending", "downloading", "retry", "completed"):
                return _row_to_dict(existing, bool_fields={"is_sticker_like", "replace_existing"})
            if status == "failed" and not requeue_failed:
                return _row_to_dict(existing, bool_fields={"is_sticker_like", "replace_existing"})
            self._conn.execute(
                """
                UPDATE media_download_jobs
                SET topic_id = ?,
                    media_kind = ?,
                    is_sticker_like = ?,
                    replace_existing = ?,
                    target_edited_at = ?,
                    status = 'pending',
                    attempts = 0,
                    max_attempts = ?,
                    next_attempt_at = NULL,
                    last_error = NULL,
                    error_code = NULL,
                    updated_at = ?,
                    completed_at = NULL
                WHERE job_id = ?
                """,
                (
                    int(topic_id or 0),
                    media_kind,
                    sticker_flag,
                    replace_flag,
                    target_edited_at,
                    attempts_limit,
                    ts,
                    existing["job_id"],
                ),
            )
            refreshed = self._conn.execute(
                "SELECT * FROM media_download_jobs WHERE job_id = ?",
                (existing["job_id"],),
            ).fetchone()
            return _row_to_dict(refreshed, bool_fields={"is_sticker_like", "replace_existing"}) if refreshed else None

        job_id = f"mdj_{uuid.uuid4().hex[:12]}"
        self._conn.execute(
            """
            INSERT INTO media_download_jobs(
              job_id, source, account_id, chat_id, message_id, topic_id, media_kind,
              is_sticker_like, replace_existing, target_edited_at, pending_file_path,
              status, attempts, max_attempts, claim_token,
              next_attempt_at, last_error, error_code, created_at, updated_at, completed_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, 'pending', 0, ?, 0, NULL, NULL, NULL, ?, ?, NULL)
            """,
            (
                job_id,
                source,
                account_id,
                int(chat_id),
                int(message_id),
                int(topic_id or 0),
                media_kind,
                sticker_flag,
                replace_flag,
                target_edited_at,
                attempts_limit,
                ts,
                ts,
            ),
        )
        inserted = self._conn.execute(
            "SELECT * FROM media_download_jobs WHERE job_id = ?",
            (job_id,),
        ).fetchone()
        return _row_to_dict(inserted, bool_fields={"is_sticker_like", "replace_existing"}) if inserted else None

    def enqueue_media_download_job(
        self,
        *,
        source: str = SOURCE_TELEGRAM,
        account_id: str,
        chat_id: int,
        message_id: int,
        topic_id: int = 0,
        media_kind: str | None = None,
        is_sticker_like: bool = False,
        max_attempts: int = 8,
        requeue_failed: bool = False,
        replace_existing: bool = False,
        target_edited_at: str | None = None,
    ) -> dict[str, Any] | None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = utc_now_iso()
                before_changes = self._conn.total_changes
                job = self._enqueue_media_download_job_unlocked(
                    source=source,
                    account_id=account_id,
                    chat_id=chat_id,
                    message_id=message_id,
                    topic_id=topic_id,
                    media_kind=media_kind,
                    is_sticker_like=is_sticker_like,
                    max_attempts=max_attempts,
                    requeue_failed=requeue_failed,
                    replace_existing=replace_existing,
                    target_edited_at=target_edited_at,
                    now=now,
                )
                if self._conn.total_changes > before_changes:
                    self._conn.commit()
                else:
                    self._conn.rollback()
                return job
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def _find_claimable_media_job_unlocked(
        self,
        source: str,
        account_id: str,
        now: str,
        stale_before: str,
    ) -> sqlite3.Row | None:
        """Select the earliest due/stale media download job using indexed lookups only."""
        candidates: list[sqlite3.Row] = []
        for status in ("pending", "retry"):
            immediate = self._conn.execute(
                """
                SELECT *
                FROM media_download_jobs
                WHERE source = ?
                  AND account_id = ?
                  AND status = ?
                  AND next_attempt_at IS NULL
                ORDER BY created_at ASC, job_id ASC
                LIMIT 1
                """,
                (source, account_id, status),
            ).fetchone()
            if immediate is not None:
                candidates.append(immediate)
            scheduled = self._conn.execute(
                """
                SELECT *
                FROM media_download_jobs
                WHERE source = ?
                  AND account_id = ?
                  AND status = ?
                  AND next_attempt_at <= ?
                ORDER BY next_attempt_at ASC, created_at ASC, job_id ASC
                LIMIT 1
                """,
                (source, account_id, status, now),
            ).fetchone()
            if scheduled is not None:
                candidates.append(scheduled)
        stale_downloading = self._conn.execute(
            """
            SELECT *
            FROM media_download_jobs
            WHERE source = ?
              AND account_id = ?
              AND status = 'downloading'
              AND updated_at <= ?
              AND attempts < max_attempts
            ORDER BY COALESCE(next_attempt_at, created_at) ASC, created_at ASC, job_id ASC
            LIMIT 1
            """,
            (source, account_id, stale_before),
        ).fetchone()
        if stale_downloading is not None:
            candidates.append(stale_downloading)
        if not candidates:
            return None
        return min(
            candidates,
            key=lambda row: (
                str(row["next_attempt_at"] or row["created_at"]),
                str(row["created_at"]),
                str(row["job_id"]),
            ),
        )

    def _has_expired_downloading_media_job_unlocked(
        self,
        source: str,
        account_id: str,
        stale_before: str,
    ) -> bool:
        row = self._conn.execute(
            """
            SELECT 1
            FROM media_download_jobs
            WHERE source = ?
              AND account_id = ?
              AND status = 'downloading'
              AND updated_at <= ?
              AND attempts >= max_attempts
            LIMIT 1
            """,
            (source, account_id, stale_before),
        ).fetchone()
        return row is not None

    def claim_media_download_job(
        self,
        account_id: str,
        *,
        source: str = SOURCE_TELEGRAM,
        stale_seconds: float = 300.0,
        expected_generation: int | None = None,
    ) -> dict[str, Any] | None:
        with self._lock:
            # Lock-free read fast-path avoids acquiring a write lock on every idle poll.
            if expected_generation is not None and not self._account_generation_matches_unlocked(
                source,
                account_id,
                expected_generation,
            ):
                return None
            quick_now_dt = datetime.now(dt_timezone.utc)
            quick_now = quick_now_dt.isoformat()
            quick_stale_before = (
                quick_now_dt - timedelta(seconds=max(0.0, float(stale_seconds)))
            ).isoformat()
            if (
                self._find_claimable_media_job_unlocked(source, account_id, quick_now, quick_stale_before) is None
                and not self._has_expired_downloading_media_job_unlocked(source, account_id, quick_stale_before)
            ):
                return None

            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is not None and not self._account_generation_matches_unlocked(
                    source,
                    account_id,
                    expected_generation,
                ):
                    self._conn.rollback()
                    return None
                now_dt = datetime.now(dt_timezone.utc)
                now = now_dt.isoformat()
                stale_before = (now_dt - timedelta(seconds=max(0.0, float(stale_seconds)))).isoformat()
                expired = self._conn.execute(
                    """
                    UPDATE media_download_jobs
                    SET status = 'failed',
                        error_code = COALESCE(error_code, 'media_download_stale_exhausted'),
                        last_error = COALESCE(last_error, 'stale download lease exhausted max attempts'),
                        next_attempt_at = NULL,
                        updated_at = ?,
                        completed_at = ?
                    WHERE source = ?
                      AND account_id = ?
                      AND status = 'downloading'
                      AND updated_at <= ?
                      AND attempts >= max_attempts
                    """,
                    (now, now, source, account_id, stale_before),
                )
                row = self._find_claimable_media_job_unlocked(source, account_id, now, stale_before)
                if row is None:
                    if expired.rowcount > 0:
                        self._conn.commit()
                    else:
                        self._conn.rollback()
                    return None
                cur = self._conn.execute(
                    """
                    UPDATE media_download_jobs
                    SET status = 'downloading',
                        claim_token = claim_token + 1,
                        attempts = attempts + 1,
                        next_attempt_at = NULL,
                        updated_at = ?
                    WHERE job_id = ? AND claim_token = ?
                    """,
                    (now, row["job_id"], int(row["claim_token"])),
                )
                if cur.rowcount == 0:
                    if expired.rowcount > 0:
                        self._conn.commit()
                    else:
                        self._conn.rollback()
                    return None
                claimed = self._conn.execute(
                    "SELECT * FROM media_download_jobs WHERE job_id = ?",
                    (row["job_id"],),
                ).fetchone()
                self._conn.commit()
                return _row_to_dict(claimed, bool_fields={"is_sticker_like", "replace_existing"}) if claimed else None
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def next_media_download_due_at(
        self,
        account_id: str,
        *,
        source: str = SOURCE_TELEGRAM,
        stale_seconds: float = 300.0,
    ) -> str | None:
        with self._lock:
            immediate = self._conn.execute(
                """
                SELECT 1
                FROM media_download_jobs
                WHERE source = ? AND account_id = ?
                  AND status IN ('pending', 'retry')
                  AND next_attempt_at IS NULL
                LIMIT 1
                """,
                (source, account_id),
            ).fetchone()
            if immediate is not None:
                return utc_now_iso()
            next_row = self._conn.execute(
                """
                SELECT MIN(next_attempt_at) AS due_at
                FROM media_download_jobs
                WHERE source = ? AND account_id = ?
                  AND status IN ('pending', 'retry')
                  AND next_attempt_at IS NOT NULL
                """,
                (source, account_id),
            ).fetchone()
            downloading_row = self._conn.execute(
                """
                SELECT MIN(updated_at) AS oldest_updated_at
                FROM media_download_jobs
                WHERE source = ? AND account_id = ?
                  AND status = 'downloading'
                """,
                (source, account_id),
            ).fetchone()
        candidates: list[str] = []
        if next_row is not None and next_row["due_at"]:
            candidates.append(str(next_row["due_at"]))
        if downloading_row is not None and downloading_row["oldest_updated_at"]:
            try:
                started = datetime.fromisoformat(str(downloading_row["oldest_updated_at"]))
                if started.tzinfo is None:
                    started = started.replace(tzinfo=dt_timezone.utc)
                stale_due = (started + timedelta(seconds=max(0.0, float(stale_seconds)))).isoformat()
                candidates.append(stale_due)
            except ValueError:
                pass
        return min(candidates) if candidates else None

    def heartbeat_media_download_job(
        self,
        job_id: str,
        *,
        expected_claim_token: int,
        expected_generation: int | None = None,
    ) -> bool:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is not None:
                    row = self._conn.execute(
                        """
                        SELECT source, account_id
                        FROM media_download_jobs
                        WHERE job_id = ? AND status = 'downloading' AND claim_token = ?
                        """,
                        (job_id, int(expected_claim_token)),
                    ).fetchone()
                    if row is None or not self._account_generation_matches_unlocked(
                        str(row["source"]),
                        str(row["account_id"]),
                        expected_generation,
                    ):
                        self._conn.rollback()
                        return False
                now = utc_now_iso()
                cur = self._conn.execute(
                    """
                    UPDATE media_download_jobs
                    SET updated_at = ?
                    WHERE job_id = ? AND status = 'downloading' AND claim_token = ?
                    """,
                    (now, job_id, int(expected_claim_token)),
                )
                if cur.rowcount > 0:
                    self._conn.commit()
                    return True
                self._conn.rollback()
                return False
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def record_media_download_pending_path(
        self,
        job_id: str,
        *,
        expected_claim_token: int,
        pending_file_path: str,
        expected_generation: int | None = None,
    ) -> str:
        """Persist an exclusive target file path before os.replace; returns ok, stale_claim, pending_uncleaned, or path_conflict."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = utc_now_iso()
                row = self._conn.execute(
                    """
                    SELECT source, account_id, pending_file_path
                    FROM media_download_jobs
                    WHERE job_id = ? AND status = 'downloading' AND claim_token = ?
                    """,
                    (job_id, int(expected_claim_token)),
                ).fetchone()
                if row is None:
                    self._conn.rollback()
                    return "stale_claim"
                if expected_generation is not None and not self._account_generation_matches_unlocked(
                    str(row["source"]),
                    str(row["account_id"]),
                    expected_generation,
                ):
                    self._conn.rollback()
                    return "stale_claim"
                existing_pending = row["pending_file_path"]
                if existing_pending and str(existing_pending) != pending_file_path:
                    self._conn.rollback()
                    return "pending_uncleaned"
                conflict_file = self._conn.execute(
                    "SELECT 1 FROM media_files WHERE file_path = ? LIMIT 1",
                    (pending_file_path,),
                ).fetchone()
                conflict_job = self._conn.execute(
                    "SELECT 1 FROM media_download_jobs WHERE pending_file_path = ? AND job_id != ? LIMIT 1",
                    (pending_file_path, job_id),
                ).fetchone()
                multi_conflict = False
                if conflict_job is None:
                    multi_rows = self._conn.execute(
                        "SELECT pending_file_path FROM media_download_jobs WHERE pending_file_path LIKE '[%' AND job_id != ?",
                        (job_id,),
                    ).fetchall()
                    multi_conflict = any(
                        pending_file_path in _parse_pending_paths(r[0]) for r in multi_rows
                    )
                if conflict_file is not None or conflict_job is not None or multi_conflict:
                    self._conn.rollback()
                    return "path_conflict"
                cur = self._conn.execute(
                    """
                    UPDATE media_download_jobs
                    SET pending_file_path = ?,
                        updated_at = ?
                    WHERE job_id = ? AND status = 'downloading' AND claim_token = ?
                      AND (pending_file_path IS NULL OR pending_file_path = ?)
                    """,
                    (pending_file_path, now, job_id, int(expected_claim_token), pending_file_path),
                )
                if cur.rowcount > 0:
                    self._conn.commit()
                    return "ok"
                self._conn.rollback()
                return "stale_claim"
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def complete_media_download_job(
        self,
        job_id: str,
        *,
        expected_claim_token: int,
        expected_generation: int | None = None,
    ) -> bool:
        remaining_pending: str | None = None
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = utc_now_iso()
                row = self._conn.execute(
                    """
                    SELECT source, account_id, pending_file_path
                    FROM media_download_jobs
                    WHERE job_id = ? AND status = 'downloading' AND claim_token = ?
                    """,
                    (job_id, int(expected_claim_token)),
                ).fetchone()
                if row is None:
                    self._conn.rollback()
                    return False
                if expected_generation is not None and not self._account_generation_matches_unlocked(
                    str(row["source"]),
                    str(row["account_id"]),
                    expected_generation,
                ):
                    self._conn.rollback()
                    return False
                remaining_pending = self._filter_unreferenced_pending_paths_unlocked(row["pending_file_path"])
                cur = self._conn.execute(
                    """
                    UPDATE media_download_jobs
                    SET status = 'completed',
                        replace_existing = 0,
                        pending_file_path = ?,
                        next_attempt_at = NULL,
                        last_error = NULL,
                        error_code = NULL,
                        updated_at = ?,
                        completed_at = ?
                    WHERE job_id = ? AND status = 'downloading' AND claim_token = ?
                    """,
                    (remaining_pending, now, now, job_id, int(expected_claim_token)),
                )
                if cur.rowcount <= 0:
                    self._conn.rollback()
                    return False
                self._conn.commit()
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise
        if remaining_pending is not None:
            self.cleanup_media_download_pending_path(
                job_id,
                expected_claim_token=expected_claim_token,
                require_downloading=False,
                expected_generation=expected_generation,
            )
        return True
