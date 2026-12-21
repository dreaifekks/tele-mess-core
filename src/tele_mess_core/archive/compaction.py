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
from tele_mess_core.archive.media_cleanup import _parse_pending_paths
from tele_mess_core.archive.migrations import LAST_EVENT_SEQ_META


class StorageCompactionMixin:
    """Operation event logs, archive state metrics, raw_json/daily-package pruning, and VACUUM compaction."""

    def add_operation_event(
        self,
        event: OperationEventRecord,
        *,
        expected_generation: int | None = None,
    ) -> int:
        occurred_at = event.occurred_at or utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is not None and not self._account_generation_matches_unlocked(
                    event.source,
                    event.account_id,
                    expected_generation,
                ):
                    self._conn.rollback()
                    return 0
                cur = self._conn.execute(
                    """
                    INSERT INTO operation_events(
                      source, account_id, operation, status, subject_type, subject_id,
                      error_code, message, retry_after, occurred_at, raw_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event.source,
                        event.account_id,
                        event.operation,
                        event.status,
                        event.subject_type,
                        event.subject_id,
                        event.error_code,
                        event.message,
                        event.retry_after,
                        occurred_at,
                        event.raw_json,
                    ),
                )
                self._conn.commit()
                return int(cur.lastrowid)
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def list_operation_events(
        self,
        account_id: str | None = None,
        status: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = """
            SELECT e.id, e.source, e.account_id, e.operation, e.status, e.subject_type, e.subject_id,
                   e.error_code, e.message, e.retry_after, e.occurred_at, e.raw_json,
                   m.chat_id AS subject_chat_id,
                   m.message_id AS subject_message_id,
                   m.topic_id AS subject_topic_id,
                   m.sent_at AS subject_sent_at,
                   m.text AS subject_text,
                   m.media_kind AS subject_media_kind,
                   COALESCE(mc.title, mo.title) AS subject_chat_title,
                   o.origin_id AS subject_origin_id,
                   o.topic_id AS subject_origin_topic_id,
                   o.title AS subject_origin_title,
                   o.origin_type AS subject_origin_type
            FROM operation_events e
            LEFT JOIN messages m
              ON e.subject_type = 'message'
             AND instr(e.subject_id, '/') > 0
             AND m.source = e.source
             AND m.account_id = e.account_id
             AND m.chat_id = CAST(substr(e.subject_id, 1, instr(e.subject_id, '/') - 1) AS INTEGER)
             AND m.message_id = CAST(substr(e.subject_id, instr(e.subject_id, '/') + 1) AS INTEGER)
            LEFT JOIN chats mc
              ON mc.source = m.source
             AND mc.account_id = m.account_id
             AND mc.chat_id = m.chat_id
            LEFT JOIN origins mo
              ON mo.source = m.source
             AND mo.account_id = m.account_id
             AND mo.origin_id = m.chat_id
             AND mo.topic_id = COALESCE(m.topic_id, 0)
            LEFT JOIN origins o
              ON e.subject_type = 'origin'
             AND o.source = e.source
             AND o.account_id = e.account_id
             AND o.origin_id = CAST(e.subject_id AS INTEGER)
             AND o.topic_id = 0
        """
        clauses: list[str] = []
        params: list[Any] = []
        if account_id is not None:
            clauses.append("e.account_id = ?")
            params.append(account_id)
        if status is not None:
            clauses.append("e.status = ?")
            params.append(status)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY e.id DESC LIMIT ?"
        params.append(_bounded_limit(limit, max_limit=500))
        with self._lock:
            rows = self._conn.execute(sql, tuple(params)).fetchall()
        return [_row_to_dict(row, json_fields={"raw_json"}) for row in rows]

    def delete_operation_events(self, ids: list[int]) -> int:
        clean_ids: list[int] = []
        for item in ids:
            try:
                event_id = int(item)
            except (TypeError, ValueError):
                continue
            if event_id > 0:
                clean_ids.append(event_id)
        if not clean_ids:
            return 0
        placeholders = ",".join("?" for _ in clean_ids)
        with self._lock:
            cur = self._conn.execute(f"DELETE FROM operation_events WHERE id IN ({placeholders})", tuple(clean_ids))
            self._conn.commit()
            return max(cur.rowcount, 0)

    def state(self) -> dict[str, Any]:
        with self._lock:
            meta_seq_raw = self.get_meta(LAST_EVENT_SEQ_META)
            try:
                meta_seq = max(0, int(meta_seq_raw)) if meta_seq_raw is not None else 0
            except (TypeError, ValueError):
                meta_seq = 0
            max_msg_row = self._conn.execute(
                "SELECT COALESCE(MAX(event_seq), 0) AS seq FROM messages WHERE event_seq > 0"
            ).fetchone()
            last_event_seq = max(meta_seq, int(max_msg_row["seq"] if max_msg_row else 0))
            message_count = self._conn.execute("SELECT COUNT(*) AS count FROM messages").fetchone()
            operation_error_count = self._conn.execute(
                "SELECT COUNT(*) AS count FROM operation_events WHERE status IN ('failed', 'partial', 'rate_limited')"
            ).fetchone()
            media_counts = self._conn.execute(
                """
                SELECT
                  SUM(CASE WHEN status IN ('pending', 'downloading', 'retry') THEN 1 ELSE 0 END) AS pending_count,
                  SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_count
                FROM media_download_jobs
                """
            ).fetchone()
            return {
                "database_id": self.get_meta("database_id"),
                "schema_version": int(self.get_meta("schema_version") or 0),
                "last_event_seq": last_event_seq,
                "message_count": message_count["count"],
                "operation_error_count": operation_error_count["count"],
                "media_download_pending": int((media_counts["pending_count"] or 0) if media_counts else 0),
                "media_download_failed": int((media_counts["failed_count"] or 0) if media_counts else 0),
                "server_time": utc_now_iso(),
            }

    def message_raw_json_stats(self, cutoff_sent_at: str | None = None) -> dict[str, int]:
        clauses = ["raw_json IS NOT NULL"]
        params: list[Any] = []
        if cutoff_sent_at is not None:
            clauses.append("sent_at < ?")
            params.append(cutoff_sent_at)
        with self._lock:
            row = self._conn.execute(
                f"""
                SELECT
                  COUNT(*) AS message_count,
                  COALESCE(SUM(LENGTH(CAST(raw_json AS BLOB))), 0) AS raw_json_bytes
                FROM messages
                WHERE {" AND ".join(clauses)}
                """,
                tuple(params),
            ).fetchone()
        return {
            "message_count": int(row["message_count"] if row else 0),
            "raw_json_bytes": int(row["raw_json_bytes"] if row else 0),
        }

    @contextmanager
    def _without_secure_delete_unlocked(self):
        orig = int(self._conn.execute("PRAGMA secure_delete").fetchone()[0])
        token = {0: "OFF", 1: "ON", 2: "FAST"}.get(orig, "ON")
        changed = False
        if orig != 0 and not self._conn.in_transaction:
            self._conn.execute("PRAGMA secure_delete = OFF")
            changed = True
        try:
            yield
        finally:
            if changed:
                if self._conn.in_transaction:
                    self._conn.rollback()
                self._conn.execute(f"PRAGMA secure_delete = {token}")

    def clear_message_raw_json_before(
        self,
        cutoff_sent_at: str,
        *,
        batch_size: int = 10_000,
    ) -> dict[str, int]:
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        before = self.message_raw_json_stats(cutoff_sent_at=cutoff_sent_at)
        removed_count = 0
        last_rowid = 0
        while True:
            with self._lock:
                with self._without_secure_delete_unlocked():
                    rows = self._conn.execute(
                        """
                        SELECT rowid
                        FROM messages
                        WHERE rowid > ?
                          AND raw_json IS NOT NULL
                          AND sent_at < ?
                        ORDER BY rowid
                        LIMIT ?
                        """,
                        (last_rowid, cutoff_sent_at, batch_size),
                    ).fetchall()
                    if not rows:
                        break
                    first_rowid = int(rows[0]["rowid"])
                    last_rowid = int(rows[-1]["rowid"])
                    cur = self._conn.execute(
                        """
                        UPDATE messages
                        SET raw_json = NULL
                        WHERE rowid BETWEEN ? AND ?
                          AND raw_json IS NOT NULL
                          AND sent_at < ?
                        """,
                        (first_rowid, last_rowid, cutoff_sent_at),
                    )
                    self._conn.commit()
                    removed_count += max(cur.rowcount, 0)
        return {
            "message_count": int(removed_count),
            "raw_json_bytes": before["raw_json_bytes"],
        }

    def _non_imported_plain_text_sql_filter_unlocked(self) -> str:
        parts = ["raw_json IS NOT NULL", "has_media = 0", "source = 'telegram'"]
        if self._has_column("messages", "is_imported"):
            parts.append("is_imported = 0")
        if self._has_column("messages", "last_event_type"):
            parts.append("last_event_type != 'import'")
        if self._has_table("events"):
            parts.append(
                "NOT EXISTS (SELECT 1 FROM events e WHERE e.source = messages.source "
                "AND e.account_id = messages.account_id AND e.chat_id = messages.chat_id "
                "AND e.message_id = messages.message_id AND e.event_type = 'import')"
            )
        return " AND ".join(parts)

    def plain_text_message_raw_json_stats(
        self,
        *,
        exclude_before_sent_at: str | None = None,
    ) -> dict[str, int]:
        with self._lock:
            where_filter = self._non_imported_plain_text_sql_filter_unlocked()
            params: list[Any] = []
            if exclude_before_sent_at is not None:
                where_filter = f"({where_filter}) AND NOT (sent_at < ?)"
                params.append(exclude_before_sent_at)
            row = self._conn.execute(
                f"""
                SELECT
                  COUNT(*) AS message_count,
                  COALESCE(SUM(LENGTH(CAST(raw_json AS BLOB))), 0) AS raw_json_bytes
                FROM messages
                WHERE {where_filter}
                """,
                tuple(params),
            ).fetchone()
        return {
            "message_count": int(row["message_count"] if row else 0),
            "raw_json_bytes": int(row["raw_json_bytes"] if row else 0),
        }

    def user_raw_json_count(self) -> int:
        with self._lock:
            if not self._has_table("users") or not self._has_column("users", "raw_json"):
                return 0
            row = self._conn.execute("SELECT COUNT(*) FROM users WHERE raw_json IS NOT NULL").fetchone()
        return int(row[0]) if row is not None else 0

    def ok_operation_events_count_before(self, cutoff_occurred_at: str) -> int:
        with self._lock:
            if not self._has_table("operation_events"):
                return 0
            row = self._conn.execute(
                "SELECT COUNT(*) FROM operation_events WHERE status = 'ok' AND occurred_at < ?",
                (cutoff_occurred_at,),
            ).fetchone()
        return int(row[0]) if row is not None else 0

    def clear_plain_text_message_raw_json(self, *, batch_size: int = 10_000) -> dict[str, int]:
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        before = self.plain_text_message_raw_json_stats()
        raw_bytes = int(before["raw_json_bytes"])
        with self._lock:
            where_filter = self._non_imported_plain_text_sql_filter_unlocked()
        removed_count = 0
        last_rowid = 0
        while True:
            with self._lock:
                with self._without_secure_delete_unlocked():
                    rows = self._conn.execute(
                        f"""
                        SELECT rowid
                        FROM messages
                        WHERE rowid > ?
                          AND {where_filter}
                        ORDER BY rowid
                        LIMIT ?
                        """,
                        (last_rowid, batch_size),
                    ).fetchall()
                    if not rows:
                        break
                    first_rowid = int(rows[0]["rowid"])
                    last_rowid = int(rows[-1]["rowid"])
                    cur = self._conn.execute(
                        f"""
                        UPDATE messages
                        SET raw_json = NULL
                        WHERE rowid BETWEEN ? AND ?
                          AND {where_filter}
                        """,
                        (first_rowid, last_rowid),
                    )
                    self._conn.commit()
                    removed_count += max(cur.rowcount, 0)
        return {
            "message_count": int(removed_count),
            "raw_json_bytes": raw_bytes,
        }

    def clear_user_raw_json(self, *, batch_size: int = 10_000) -> int:
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        cleared = 0
        last_rowid = 0
        while True:
            with self._lock:
                with self._without_secure_delete_unlocked():
                    rows = self._conn.execute(
                        "SELECT rowid FROM users WHERE rowid > ? AND raw_json IS NOT NULL ORDER BY rowid ASC LIMIT ?",
                        (last_rowid, batch_size),
                    ).fetchall()
                    if not rows:
                        break
                    first_rowid = int(rows[0]["rowid"])
                    last_rowid = int(rows[-1]["rowid"])
                    cur = self._conn.execute(
                        "UPDATE users SET raw_json = NULL WHERE rowid BETWEEN ? AND ? AND raw_json IS NOT NULL",
                        (first_rowid, last_rowid),
                    )
                    self._conn.commit()
                    cleared += max(cur.rowcount, 0)
        return cleared

    def prune_ok_operation_events_before(
        self,
        cutoff_occurred_at: str,
        *,
        batch_size: int = 10_000,
        checkpoint_every_batches: int = 4,
    ) -> int:
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        deleted_total = 0
        batches = 0
        last_rowid = 0
        while True:
            with self._lock:
                with self._without_secure_delete_unlocked():
                    rows = self._conn.execute(
                        """
                        SELECT rowid
                        FROM operation_events
                        WHERE rowid > ?
                          AND status = 'ok'
                          AND occurred_at < ?
                        ORDER BY rowid ASC
                        LIMIT ?
                        """,
                        (last_rowid, cutoff_occurred_at, batch_size),
                    ).fetchall()
                    if not rows:
                        break
                    first_rowid = int(rows[0][0])
                    last_rowid = int(rows[-1][0])
                    cur = self._conn.execute(
                        """
                        DELETE FROM operation_events
                        WHERE rowid BETWEEN ? AND ?
                          AND status = 'ok'
                          AND occurred_at < ?
                        """,
                        (first_rowid, last_rowid, cutoff_occurred_at),
                    )
                    self._conn.commit()
                    deleted_total += max(cur.rowcount, 0)
                    batches += 1
                    if not self._is_memory and checkpoint_every_batches > 0 and batches % checkpoint_every_batches == 0:
                        self._conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        return deleted_total

    def iter_active_media_file_paths(self, *, batch_size: int = 5_000) -> Iterable[str]:
        last_rowid = 0
        while True:
            with self._lock:
                rows = self._conn.execute(
                    "SELECT rowid, file_path FROM media_files WHERE rowid > ? ORDER BY rowid ASC LIMIT ?",
                    (last_rowid, batch_size),
                ).fetchall()
            if not rows:
                break
            last_rowid = int(rows[-1]["rowid"])
            for row in rows:
                if row["file_path"]:
                    yield str(row["file_path"])

    def iter_pending_media_file_paths(self, *, batch_size: int = 5_000) -> Iterable[str]:
        last_rowid = 0
        while True:
            with self._lock:
                rows = self._conn.execute(
                    """
                    SELECT rowid, pending_file_path
                    FROM media_download_jobs
                    WHERE rowid > ? AND pending_file_path IS NOT NULL
                    ORDER BY rowid ASC
                    LIMIT ?
                    """,
                    (last_rowid, batch_size),
                ).fetchall()
            if not rows:
                break
            last_rowid = int(rows[-1]["rowid"])
            for row in rows:
                if row["pending_file_path"]:
                    yield str(row["pending_file_path"])

    def list_retained_package_json_paths(self) -> list[str]:
        with self._lock:
            if not self._has_table("daily_package_runs"):
                return []
            rows = self._conn.execute(
                "SELECT DISTINCT package_json_path FROM daily_package_runs WHERE package_json_path IS NOT NULL"
            ).fetchall()
        return [str(r[0]) for r in rows if r[0]]

    def all_referenced_media_paths(self) -> tuple[set[str], set[str]]:
        active = set(self.iter_active_media_file_paths())
        pending: set[str] = set()
        for raw in self.iter_pending_media_file_paths():
            pending.update(_parse_pending_paths(raw))
        return active, pending

    def _has_active_daily_package_run_unlocked(self, *, max_age_seconds: float = 21600.0) -> bool:
        now_dt = datetime.now(dt_timezone.utc)
        now_iso = now_dt.isoformat()
        cutoff = (now_dt - timedelta(seconds=max(60.0, float(max_age_seconds)))).isoformat()
        has_pkg_table = self._has_table("daily_package_runs")
        if has_pkg_table:
            row = self._conn.execute(
                """
                SELECT 1
                FROM daily_package_runs
                WHERE status = 'running'
                  AND finished_at IS NULL
                  AND COALESCE(started_at, '') >= ?
                LIMIT 1
                """,
                (cutoff,),
            ).fetchone()
            if row is not None:
                return True
        if self._has_table("daily_summary_jobs"):
            pkg_not_completed_clause = (
                """
                  AND (
                    package_run_id IS NULL
                    OR NOT EXISTS (
                      SELECT 1
                      FROM daily_package_runs p
                      WHERE p.run_id = daily_summary_jobs.package_run_id
                        AND p.status = 'completed'
                        AND p.finished_at IS NOT NULL
                    )
                  )
                """
                if has_pkg_table
                else ""
            )
            jrow = self._conn.execute(
                f"""
                SELECT 1
                FROM daily_summary_jobs
                WHERE status = 'running'
                  AND finished_at IS NULL
                  AND (
                    (lease_until IS NOT NULL AND lease_until >= ?)
                    OR COALESCE(heartbeat_at, updated_at, started_at, '') >= ?
                  )
                  {pkg_not_completed_clause}
                LIMIT 1
                """,
                (now_iso, cutoff),
            ).fetchone()
            if jrow is not None:
                return True
        return False

    def has_active_daily_package_run(self, *, max_age_seconds: float = 21600.0) -> bool:
        with self._lock:
            return self._has_active_daily_package_run_unlocked(max_age_seconds=max_age_seconds)

    def is_initialized_archive(self) -> bool:
        with self._lock:
            return self._has_table("messages") and self._has_table("media_files") and self._has_table("meta")

    def total_message_count(self) -> int:
        with self._lock:
            if not self._has_table("messages"):
                return 0
            row = self._conn.execute("SELECT COUNT(*) FROM messages").fetchone()
            return int(row[0]) if row is not None else 0

    def _is_media_path_tracked_unlocked(self, file_path: str) -> bool:
        resolved_target = str(Path(file_path).expanduser().resolve())
        if self._media_file_path_referenced_unlocked(file_path) or self._media_file_path_referenced_unlocked(resolved_target):
            return True
        exact_rows = self._conn.execute(
            "SELECT pending_file_path FROM media_download_jobs WHERE pending_file_path IS NOT NULL"
        ).fetchall()
        for r in exact_rows:
            for p in _parse_pending_paths(r[0]):
                if p == file_path or str(Path(p).expanduser().resolve()) == resolved_target:
                    return True
        return False

    def is_media_path_tracked(self, file_path: str) -> bool:
        with self._lock:
            if self._read_only:
                self._conn.execute("BEGIN")
            else:
                self._conn.execute("BEGIN IMMEDIATE")
            try:
                return self._is_media_path_tracked_unlocked(file_path)
            finally:
                if self._conn.in_transaction:
                    self._conn.rollback()

    def act_on_unreferenced_media_candidate(
        self,
        file_path: str,
        *,
        expected_dev: int,
        expected_ino: int,
        action: Callable[[Path], bool],
        is_external_protected: Callable[[str], bool] | None = None,
        extra_daily_roots: Iterable[Path] = (),
    ) -> bool:
        """Verify a media candidate is untracked and execute quarantine/delete inside one BEGIN IMMEDIATE transaction."""
        candidate = Path(file_path)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if self._has_active_daily_package_run_unlocked():
                    return False
                if self._is_media_path_tracked_unlocked(file_path):
                    return False
                pkg_protected, has_unreadable_pkg = self._retained_daily_package_protected_paths_unlocked(
                    [file_path],
                    extra_daily_roots=extra_daily_roots,
                )
                if has_unreadable_pkg or bool(pkg_protected):
                    return False
                if is_external_protected is not None and is_external_protected(file_path):
                    return False
                try:
                    cur_st = candidate.lstat()
                except OSError:
                    return False
                if os.path.islink(candidate) or not os.path.isfile(candidate):
                    return False
                if (int(cur_st.st_dev), int(cur_st.st_ino)) != (int(expected_dev), int(expected_ino)):
                    return False
                return bool(action(candidate))
            finally:
                if self._conn.in_transaction:
                    self._conn.rollback()

    def list_all_daily_package_runs_for_cleanup(self) -> list[dict[str, Any]]:
        with self._lock:
            pkg_rows = self._conn.execute(
                """
                SELECT run_id, status, date, timezone, output_dir, package_json_path, package_md_path,
                       important_origin_count, started_at, finished_at
                FROM daily_package_runs
                ORDER BY started_at ASC
                """
            ).fetchall()
            sum_rows = self._conn.execute(
                """
                SELECT run_id, status, package_run_id, output_dir, summary_path, started_at, finished_at
                FROM daily_summary_runs
                WHERE package_run_id IS NOT NULL
                """
            ).fetchall()
            job_rows = self._conn.execute(
                """
                SELECT job_id, status, date, package_run_id, summary_run_id, started_at, finished_at, updated_at
                FROM daily_summary_jobs
                """
            ).fetchall()
            active_outbox_rows = self._conn.execute(
                """
                SELECT DISTINCT summary_run_id, job_id
                FROM delivery_outbox
                WHERE status IN ('pending', 'retry', 'sending')
                """
            ).fetchall()
        sums_by_pkg: dict[str, list[dict[str, Any]]] = {}
        for row in sum_rows:
            item = dict(row)
            sums_by_pkg.setdefault(str(item["package_run_id"]), []).append(item)
        jobs = [dict(row) for row in job_rows]
        active_outbox_sum_ids = {str(row["summary_run_id"]) for row in active_outbox_rows if row["summary_run_id"]}
        active_outbox_job_ids = {str(row["job_id"]) for row in active_outbox_rows if row["job_id"]}
        results: list[dict[str, Any]] = []
        for row in pkg_rows:
            pkg = dict(row)
            pkg_id = str(pkg["run_id"])
            linked_sums = sums_by_pkg.get(pkg_id, [])
            sum_ids = {str(s["run_id"]) for s in linked_sums}
            linked_jobs = [
                j
                for j in jobs
                if j.get("package_run_id") == pkg_id
                or (j.get("summary_run_id") and str(j["summary_run_id"]) in sum_ids)
                or (
                    not j.get("package_run_id")
                    and j.get("date") == pkg.get("date")
                    and j.get("status") in {"queued", "running", "cancel_requested"}
                )
            ]
            job_ids = {str(j["job_id"]) for j in linked_jobs}
            has_active_outbox = bool(
                (sum_ids & active_outbox_sum_ids) or (job_ids & active_outbox_job_ids)
            )
            pkg["summary_runs"] = linked_sums
            pkg["jobs"] = linked_jobs
            pkg["has_active_outbox"] = has_active_outbox
            results.append(pkg)
        return results

    def finalize_daily_package_cleanup_for_run(
        self,
        package_run_id: str,
        *,
        cutoff_iso: str,
        quarantine_move: Callable[[], None],
        rollback_move: Callable[[], None],
    ) -> bool:
        """Atomically re-verify package inactivity in a write transaction, quarantine files, and clear DB paths."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            moved = False
            try:
                pkg = self._conn.execute(
                    """
                    SELECT run_id, status, date, output_dir, package_json_path, package_md_path,
                           started_at, finished_at
                    FROM daily_package_runs
                    WHERE run_id = ?
                    """,
                    (package_run_id,),
                ).fetchone()
                if pkg is None or str(pkg["status"]) not in {"completed", "failed", "canceled"}:
                    self._conn.rollback()
                    return False
                pkg_ts = str(pkg["finished_at"] or pkg["started_at"] or "")
                if not pkg_ts or pkg_ts >= cutoff_iso:
                    self._conn.rollback()
                    return False
                sum_rows = self._conn.execute(
                    """
                    SELECT run_id, status, started_at, finished_at
                    FROM daily_summary_runs
                    WHERE package_run_id = ?
                    """,
                    (package_run_id,),
                ).fetchall()
                sum_ids: list[str] = []
                for srow in sum_rows:
                    if str(srow["status"]) not in {"completed", "failed", "canceled"}:
                        self._conn.rollback()
                        return False
                    sts = str(srow["finished_at"] or srow["started_at"] or "")
                    if not sts or sts >= cutoff_iso:
                        self._conn.rollback()
                        return False
                    sum_ids.append(str(srow["run_id"]))
                active_job_clauses = ["package_run_id = ?", "(package_run_id IS NULL AND date = ?)"]
                active_job_params: list[Any] = [package_run_id, pkg["date"]]
                if sum_ids:
                    placeholders = ",".join("?" for _ in sum_ids)
                    active_job_clauses.append(f"summary_run_id IN ({placeholders})")
                    active_job_params.extend(sum_ids)
                active_job = self._conn.execute(
                    f"""
                    SELECT 1 FROM daily_summary_jobs
                    WHERE status IN ('queued', 'running', 'cancel_requested')
                      AND ({' OR '.join(active_job_clauses)})
                    LIMIT 1
                    """,
                    tuple(active_job_params),
                ).fetchone()
                if active_job is not None:
                    self._conn.rollback()
                    return False
                recent_job_clauses = ["package_run_id = ?"]
                recent_job_params: list[Any] = [package_run_id]
                if sum_ids:
                    placeholders = ",".join("?" for _ in sum_ids)
                    recent_job_clauses.append(f"summary_run_id IN ({placeholders})")
                    recent_job_params.extend(sum_ids)
                recent_job = self._conn.execute(
                    f"""
                    SELECT COALESCE(finished_at, updated_at, started_at) AS ts
                    FROM daily_summary_jobs
                    WHERE {' OR '.join(recent_job_clauses)}
                    """,
                    tuple(recent_job_params),
                ).fetchall()
                if any(not row["ts"] or str(row["ts"]) >= cutoff_iso for row in recent_job):
                    self._conn.rollback()
                    return False
                job_id_rows = self._conn.execute(
                    f"SELECT job_id FROM daily_summary_jobs WHERE {' OR '.join(recent_job_clauses)}",
                    tuple(recent_job_params),
                ).fetchall()
                job_ids = [str(row[0]) for row in job_id_rows if row[0]]
                outbox_clauses: list[str] = []
                outbox_params: list[Any] = []
                if sum_ids:
                    placeholders = ",".join("?" for _ in sum_ids)
                    outbox_clauses.append(f"summary_run_id IN ({placeholders})")
                    outbox_params.extend(sum_ids)
                if job_ids:
                    placeholders = ",".join("?" for _ in job_ids)
                    outbox_clauses.append(f"job_id IN ({placeholders})")
                    outbox_params.extend(job_ids)
                if outbox_clauses:
                    active_outbox = self._conn.execute(
                        f"""
                        SELECT 1 FROM delivery_outbox
                        WHERE status IN ('pending', 'retry', 'sending')
                          AND ({' OR '.join(outbox_clauses)})
                        LIMIT 1
                        """,
                        tuple(outbox_params),
                    ).fetchone()
                    if active_outbox is not None:
                        self._conn.rollback()
                        return False

                quarantine_move()
                moved = True
                self._conn.execute(
                    """
                    UPDATE daily_package_runs
                    SET output_dir = NULL, package_json_path = NULL, package_md_path = NULL
                    WHERE run_id = ?
                    """,
                    (package_run_id,),
                )
                self._conn.execute(
                    """
                    UPDATE daily_summary_runs
                    SET output_dir = NULL, summary_path = NULL
                    WHERE package_run_id = ?
                    """,
                    (package_run_id,),
                )
                if sum_ids:
                    placeholders = ",".join("?" for _ in sum_ids)
                    self._conn.execute(
                        f"""
                        UPDATE daily_summary_records
                        SET summary_path = NULL
                        WHERE package_run_id = ? OR run_id IN ({placeholders})
                        """,
                        (package_run_id, *sum_ids),
                    )
                else:
                    self._conn.execute(
                        "UPDATE daily_summary_records SET summary_path = NULL WHERE package_run_id = ?",
                        (package_run_id,),
                    )
                self._conn.commit()
                return True
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                if moved:
                    try:
                        rollback_move()
                    except OSError:
                        pass
                raise

    def vacuum(self) -> None:
        with self._lock:
            self._conn.commit()
            self._conn.execute("VACUUM")

    def vacuum_into(self, target_path: str | Path, *, verify_fts: bool = True) -> dict[str, Any]:
        target = Path(target_path).expanduser().resolve()
        if str(self.database_path) != ":memory:" and target == self.database_path.resolve():
            raise ValueError("vacuum_into target_path must differ from the source database path")
        target.parent.mkdir(parents=True, exist_ok=True)
        try:
            reserve_fd = os.open(str(target), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError as exc:
            raise FileExistsError(f"vacuum_into target already exists: {target}") from exc
        try:
            reserve_st = os.fstat(reserve_fd)
            reserved_id = (int(reserve_st.st_dev), int(reserve_st.st_ino))
        finally:
            os.close(reserve_fd)

        tmp_target = target.parent / f".{target.name}.vacuum-{uuid.uuid4().hex}.tmp"

        def _cleanup_owned_reservation() -> None:
            tmp_target.unlink(missing_ok=True)
            try:
                cur_st = target.lstat()
            except OSError:
                return
            if (int(cur_st.st_dev), int(cur_st.st_ino)) == reserved_id:
                target.unlink(missing_ok=True)

        try:
            checkpoint = self.wal_checkpoint_truncate()
            with self._lock:
                page_size = int(self._conn.execute("PRAGMA page_size").fetchone()[0])
                page_count = int(self._conn.execute("PRAGMA page_count").fetchone()[0])
                freelist_count = int(self._conn.execute("PRAGMA freelist_count").fetchone()[0])
                src_db_id = self.get_meta("database_id")
                src_counts = _vacuum_verification_fingerprint(self._conn)
                estimated_live_bytes = max(0, page_count - freelist_count) * page_size
                free_bytes = shutil.disk_usage(target.parent).free
                required_bytes = int(estimated_live_bytes * 1.15) + (64 * 1024 * 1024)
                if free_bytes < required_bytes:
                    raise RuntimeError(
                        f"Insufficient free disk space for VACUUM INTO: free={free_bytes}B, required>={required_bytes}B"
                    )
                before_size = (
                    self.database_path.stat().st_size if self.database_path.is_file() else (page_count * page_size)
                )
                self._conn.commit()
                escaped_tmp = str(tmp_target).replace("'", "''")
                self._conn.execute(f"VACUUM INTO '{escaped_tmp}'")

            fts_rebuilt = False
            verify_conn: sqlite3.Connection | None = None
            try:
                verify_conn = sqlite3.connect(str(tmp_target))
                quick = [str(row[0]) for row in verify_conn.execute("PRAGMA quick_check").fetchall()]
                if quick != ["ok"]:
                    raise RuntimeError(f"Compacted database failed quick_check: {quick}")
                fk_errors = verify_conn.execute("PRAGMA foreign_key_check").fetchall()
                if fk_errors:
                    raise RuntimeError(f"Compacted database failed foreign_key_check: {len(fk_errors)} errors")
                if verify_fts:
                    try:
                        verify_conn.execute("INSERT INTO message_fts(message_fts, rank) VALUES('integrity-check', 1)")
                    except sqlite3.DatabaseError:
                        verify_conn.execute("INSERT INTO message_fts(message_fts) VALUES('rebuild')")
                        verify_conn.commit()
                        verify_conn.execute("INSERT INTO message_fts(message_fts, rank) VALUES('integrity-check', 1)")
                        fts_rebuilt = True
                dst_db_id_row = verify_conn.execute("SELECT value FROM meta WHERE key = 'database_id'").fetchone()
                dst_db_id = str(dst_db_id_row[0]) if dst_db_id_row is not None else None
                if dst_db_id != src_db_id:
                    raise RuntimeError(f"Compacted database_id mismatch: expected {src_db_id}, got {dst_db_id}")
                dst_counts = _vacuum_verification_fingerprint(verify_conn)
                if dst_counts != src_counts:
                    raise RuntimeError(f"Compacted message counts mismatch: expected {src_counts}, got {dst_counts}")
            finally:
                if verify_conn is not None:
                    verify_conn.close()

            cur_target_st = target.lstat()
            if (int(cur_target_st.st_dev), int(cur_target_st.st_ino)) != reserved_id:
                raise RuntimeError(f"vacuum_into reservation was replaced externally: {target}")
            os.replace(tmp_target, target)
        except Exception:
            _cleanup_owned_reservation()
            raise

        after_size = target.stat().st_size
        return {
            "target_path": str(target),
            "before_bytes": int(before_size),
            "after_bytes": int(after_size),
            "reclaimed_bytes": int(before_size - after_size),
            "checkpoint": checkpoint,
            "fts_verified": bool(verify_fts),
            "fts_rebuilt": fts_rebuilt,
        }

    def wal_checkpoint_truncate(self) -> dict[str, int]:
        with self._lock:
            row = self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        return {
            "busy": int(row[0]) if row else 0,
            "log": int(row[1]) if row else 0,
            "checkpointed": int(row[2]) if row else 0,
        }


def _vacuum_verification_fingerprint(connection: sqlite3.Connection) -> tuple[int, ...]:
    msg_cols = {str(row[1]) for row in connection.execute("PRAGMA table_info(messages)").fetchall()}
    if "event_seq" in msg_cols:
        mrow = connection.execute(
            "SELECT COUNT(*), COUNT(DISTINCT CASE WHEN event_seq > 0 THEN event_seq END), COALESCE(MAX(event_seq), 0) FROM messages"
        ).fetchone()
        base = tuple(int(x or 0) for x in mrow)
    else:
        mrow = connection.execute("SELECT COUNT(*) FROM messages").fetchone()
        base = (int(mrow[0] or 0),)
    has_events = (
        connection.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'events'").fetchone()
        is not None
    )
    if has_events:
        erow = connection.execute("SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM events").fetchone()
        return base + tuple(int(x or 0) for x in erow)
    return base
