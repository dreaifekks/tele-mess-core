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
from tele_mess_core.archive.migrations import outbox_send_random_id


class DailyStoreMixin:
    """Daily package schedules/runs, Codex summary jobs/leases, structured message points, and delivery outbox."""

    def list_messages_for_origin_window(
        self,
        source: str,
        account_id: str,
        origin_id: int,
        topic_id: int = 0,
        window_start: str = "",
        window_end: str = "",
        limit: int = 10000,
        offset: int = 0,
        exclude_topic_ids: Iterable[int] | None = None,
    ) -> list[dict[str, Any]]:
        clauses = [
            "m.source = ?",
            "m.account_id = ?",
            "m.chat_id = ?",
            "m.sent_at >= ?",
            "m.sent_at < ?",
        ]
        params: list[Any] = [source, account_id, origin_id, window_start, window_end]
        if topic_id:
            clauses.append("COALESCE(m.topic_id, 0) = ?")
            params.append(topic_id)
        elif exclude_topic_ids:
            excluded = sorted({int(tid) for tid in exclude_topic_ids if int(tid) != 0})
            if excluded:
                placeholders = ", ".join("?" for _ in excluded)
                clauses.append(f"COALESCE(m.topic_id, 0) NOT IN ({placeholders})")
                params.extend(excluded)
        sql = f"""
            SELECT
              m.source, m.account_id, m.chat_id, m.message_id, m.topic_id, m.sender_id, m.sender_name,
              m.sender_username, m.sent_at, m.edited_at, m.ingested_at, m.deleted_at,
              m.text, m.has_media, m.media_kind, m.grouped_id, m.reply_to_message_id,
              m.forward_from_id, m.forward_from_name, m.permalink, m.reactions_json,
              m.version,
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
            WHERE {" AND ".join(clauses)}
            ORDER BY m.sent_at ASC, m.message_id ASC
            LIMIT ? OFFSET ?
        """
        params.append(_bounded_limit(limit, max_limit=50000))
        params.append(max(0, int(offset)))
        with self._lock:
            rows = self._conn.execute(sql, tuple(params)).fetchall()
        return [_row_to_dict(row, json_fields={"reactions_json"}, bool_fields={"has_media"}) for row in rows]

    def get_daily_package_schedule(self) -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT enabled, time_of_day, timezone, scope_json, system_manager,
                       installed, last_installed_at, last_error, updated_at
                FROM daily_package_schedule
                WHERE id = 1
                """
            ).fetchone()
        if row is None:
            return {
                "enabled": False,
                "time_of_day": "08:00",
                "timezone": DEFAULT_TIMEZONE,
                "scope": {},
                "system_manager": "systemd-user",
                "installed": False,
                "last_installed_at": None,
                "last_error": None,
                "updated_at": None,
            }
        data = _row_to_dict(row, json_fields={"scope_json"}, bool_fields={"enabled", "installed"})
        data["scope"] = data.pop("scope_json") or {}
        return data

    def set_daily_package_schedule(self, schedule: DailyPackageScheduleRecord) -> dict[str, Any]:
        now = schedule.updated_at or utc_now_iso()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO daily_package_schedule(
                  id, enabled, time_of_day, timezone, scope_json, system_manager,
                  installed, last_installed_at, last_error, updated_at
                )
                VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                  enabled = excluded.enabled,
                  time_of_day = excluded.time_of_day,
                  timezone = excluded.timezone,
                  scope_json = excluded.scope_json,
                  system_manager = excluded.system_manager,
                  installed = excluded.installed,
                  last_installed_at = excluded.last_installed_at,
                  last_error = excluded.last_error,
                  updated_at = excluded.updated_at
                """,
                (
                    int(schedule.enabled),
                    schedule.time_of_day,
                    schedule.timezone,
                    schedule.scope_json,
                    schedule.system_manager,
                    int(schedule.installed),
                    schedule.last_installed_at,
                    schedule.last_error,
                    now,
                ),
            )
            self._conn.commit()
        return self.get_daily_package_schedule()

    def get_daily_summary_delivery(self) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT enabled, account_id, origin_id, topic_id, updated_at
                FROM daily_summary_delivery
                WHERE id = 1
                """
            ).fetchone()
        if row is None:
            return None
        return _row_to_dict(row, bool_fields={"enabled"})

    def set_daily_summary_delivery(self, delivery: DailySummaryDeliveryRecord) -> dict[str, Any]:
        now = delivery.updated_at or utc_now_iso()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO daily_summary_delivery(
                  id, enabled, account_id, origin_id, topic_id, updated_at
                )
                VALUES (1, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                  enabled = excluded.enabled,
                  account_id = excluded.account_id,
                  origin_id = excluded.origin_id,
                  topic_id = excluded.topic_id,
                  updated_at = excluded.updated_at
                """,
                (
                    int(delivery.enabled),
                    delivery.account_id,
                    delivery.origin_id,
                    int(delivery.topic_id),
                    now,
                ),
            )
            self._conn.commit()
        item = self.get_daily_summary_delivery()
        if item is None:
            raise ValueError("daily summary delivery was not persisted")
        return item

    def _execute_upsert_daily_package_run(self, run: DailyPackageRunRecord) -> None:
        started_at = run.started_at or utc_now_iso()
        self._conn.execute(
            """
            INSERT INTO daily_package_runs(
              run_id, status, date, timezone, scope_json, output_dir,
              package_json_path, package_md_path, origin_count, message_count,
              media_count, important_origin_count, progress_total, progress_current,
              progress_label, progress_json, error, started_at, finished_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(run_id) DO UPDATE SET
              status = excluded.status,
              date = excluded.date,
              timezone = excluded.timezone,
              scope_json = excluded.scope_json,
              output_dir = excluded.output_dir,
              package_json_path = excluded.package_json_path,
              package_md_path = excluded.package_md_path,
              origin_count = excluded.origin_count,
              message_count = excluded.message_count,
              media_count = excluded.media_count,
              important_origin_count = excluded.important_origin_count,
              progress_total = excluded.progress_total,
              progress_current = excluded.progress_current,
              progress_label = excluded.progress_label,
              progress_json = excluded.progress_json,
              error = excluded.error,
              started_at = CASE
                WHEN excluded.status = 'running' THEN excluded.started_at
                ELSE daily_package_runs.started_at
              END,
              finished_at = excluded.finished_at
            """,
            (
                run.run_id,
                run.status,
                run.date,
                run.timezone,
                run.scope_json,
                run.output_dir,
                run.package_json_path,
                run.package_md_path,
                int(run.origin_count),
                int(run.message_count),
                int(run.media_count),
                int(run.important_origin_count),
                int(run.progress_total),
                int(run.progress_current),
                run.progress_label,
                run.progress_json,
                run.error,
                started_at,
                run.finished_at,
            ),
        )

    def upsert_daily_package_run(self, run: DailyPackageRunRecord) -> dict[str, Any]:
        with self._lock:
            self._execute_upsert_daily_package_run(run)
            self._conn.commit()
        item = self.get_daily_package_run(run.run_id)
        if item is None:
            raise ValueError("daily package run was not persisted")
        return item

    def upsert_daily_package_run_for_job(
        self,
        run: DailyPackageRunRecord,
        *,
        job_id: str,
        worker_id: str,
        attempt: int,
        now: str | None = None,
    ) -> dict[str, Any] | None:
        required_statuses = ("running",) if run.status == "completed" else ("running", "cancel_requested")
        placeholders = ", ".join("?" for _ in required_statuses)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                effective_now = now or utc_now_iso()
                owner = self._conn.execute(
                    f"""
                    SELECT 1 FROM daily_summary_jobs
                    WHERE job_id = ? AND worker_id = ? AND attempt = ?
                      AND status IN ({placeholders})
                      AND lease_until IS NOT NULL AND lease_until >= ?
                    """,
                    (job_id, worker_id, int(attempt), *required_statuses, effective_now),
                ).fetchone()
                if owner is None:
                    self._conn.rollback()
                    return None
                self._execute_upsert_daily_package_run(run)
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        return self.get_daily_package_run(run.run_id)

    def get_daily_package_run(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT run_id, status, date, timezone, scope_json, output_dir,
                       package_json_path, package_md_path, origin_count, message_count,
                       media_count, important_origin_count, progress_total, progress_current,
                       progress_label, progress_json, error, started_at, finished_at
                FROM daily_package_runs
                WHERE run_id = ?
                """,
                (run_id,),
            ).fetchone()
        if row is None:
            return None
        data = _row_to_dict(row, json_fields={"scope_json", "progress_json"})
        data["scope"] = data.pop("scope_json") or {}
        data["progress"] = data.pop("progress_json") or {}
        return data

    def list_daily_package_runs(self, status: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        sql = """
            SELECT run_id, status, date, timezone, scope_json, output_dir,
                   package_json_path, package_md_path, origin_count, message_count,
                   media_count, important_origin_count, progress_total, progress_current,
                   progress_label, progress_json, error, started_at, finished_at
            FROM daily_package_runs
        """
        params: list[Any] = []
        if status:
            sql += " WHERE status = ?"
            params.append(status)
        sql += " ORDER BY started_at DESC LIMIT ?"
        params.append(_bounded_limit(limit, max_limit=500))
        with self._lock:
            rows = self._conn.execute(sql, tuple(params)).fetchall()
        items = []
        for row in rows:
            data = _row_to_dict(row, json_fields={"scope_json", "progress_json"})
            data["scope"] = data.pop("scope_json") or {}
            data["progress"] = data.pop("progress_json") or {}
            items.append(data)
        return items

    def _execute_upsert_daily_summary_run(self, run: DailySummaryRunRecord) -> None:
        started_at = run.started_at or utc_now_iso()
        self._conn.execute(
            """
            INSERT INTO daily_summary_runs(
              run_id, status, package_run_id, date, timezone, scope_json,
              output_dir, summary_path, provider, origin_count, group_count,
              image_count, progress_total, progress_current, progress_label,
              progress_json, error, started_at, finished_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(run_id) DO UPDATE SET
              status = excluded.status,
              package_run_id = excluded.package_run_id,
              date = excluded.date,
              timezone = excluded.timezone,
              scope_json = excluded.scope_json,
              output_dir = excluded.output_dir,
              summary_path = excluded.summary_path,
              provider = excluded.provider,
              origin_count = excluded.origin_count,
              group_count = excluded.group_count,
              image_count = excluded.image_count,
              progress_total = excluded.progress_total,
              progress_current = excluded.progress_current,
              progress_label = excluded.progress_label,
              progress_json = excluded.progress_json,
              error = excluded.error,
              finished_at = excluded.finished_at
            """,
            (
                run.run_id,
                run.status,
                run.package_run_id,
                run.date,
                run.timezone,
                run.scope_json,
                run.output_dir,
                run.summary_path,
                run.provider,
                int(run.origin_count),
                int(run.group_count),
                int(run.image_count),
                int(run.progress_total),
                int(run.progress_current),
                run.progress_label,
                run.progress_json,
                run.error,
                started_at,
                run.finished_at,
            ),
        )

    def upsert_daily_summary_run(self, run: DailySummaryRunRecord) -> dict[str, Any]:
        with self._lock:
            self._execute_upsert_daily_summary_run(run)
            self._conn.commit()
        item = self.get_daily_summary_run(run.run_id)
        if item is None:
            raise ValueError("daily summary run was not persisted")
        return item

    def upsert_daily_summary_run_for_job(
        self,
        run: DailySummaryRunRecord,
        *,
        job_id: str,
        worker_id: str,
        attempt: int,
        now: str | None = None,
    ) -> dict[str, Any] | None:
        required_statuses = ("running",) if run.status == "completed" else ("running", "cancel_requested")
        placeholders = ", ".join("?" for _ in required_statuses)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                effective_now = now or utc_now_iso()
                owner = self._conn.execute(
                    f"""
                    SELECT 1 FROM daily_summary_jobs
                    WHERE job_id = ? AND worker_id = ? AND attempt = ?
                      AND status IN ({placeholders})
                      AND lease_until IS NOT NULL AND lease_until >= ?
                    """,
                    (job_id, worker_id, int(attempt), *required_statuses, effective_now),
                ).fetchone()
                if owner is None:
                    self._conn.rollback()
                    return None
                self._execute_upsert_daily_summary_run(run)
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        return self.get_daily_summary_run(run.run_id)

    def get_daily_summary_run(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT run_id, status, package_run_id, date, timezone, scope_json,
                       output_dir, summary_path, provider, origin_count, group_count,
                       image_count, progress_total, progress_current, progress_label,
                       progress_json, error, started_at, finished_at
                FROM daily_summary_runs
                WHERE run_id = ?
                """,
                (run_id,),
            ).fetchone()
        if row is None:
            return None
        data = _row_to_dict(row, json_fields={"scope_json", "progress_json"})
        data["scope"] = data.pop("scope_json") or {}
        data["progress"] = data.pop("progress_json") or {}
        return data

    def list_daily_summary_runs(
        self,
        package_run_id: str | None = None,
        status: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = """
            SELECT run_id, status, package_run_id, date, timezone, scope_json,
                   output_dir, summary_path, provider, origin_count, group_count,
                   image_count, progress_total, progress_current, progress_label,
                   progress_json, error, started_at, finished_at
            FROM daily_summary_runs
        """
        clauses: list[str] = []
        params: list[Any] = []
        if package_run_id:
            clauses.append("package_run_id = ?")
            params.append(package_run_id)
        if status:
            clauses.append("status = ?")
            params.append(status)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY started_at DESC LIMIT ?"
        params.append(_bounded_limit(limit, max_limit=500))
        with self._lock:
            rows = self._conn.execute(sql, tuple(params)).fetchall()
        items = []
        for row in rows:
            data = _row_to_dict(row, json_fields={"scope_json", "progress_json"})
            data["scope"] = data.pop("scope_json") or {}
            data["progress"] = data.pop("progress_json") or {}
            items.append(data)
        return items

    def insert_daily_summary_job(
        self,
        job: DailySummaryJobRecord,
        *,
        require_completed_package_files: bool = False,
    ) -> dict[str, Any]:
        now = job.updated_at or utc_now_iso()
        started_at = job.started_at or now
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if require_completed_package_files and job.package_run_id:
                    pkg_row = self._conn.execute(
                        "SELECT status, package_json_path FROM daily_package_runs WHERE run_id = ?",
                        (job.package_run_id,),
                    ).fetchone()
                    if pkg_row is not None and str(pkg_row["status"]) == "completed":
                        pkg_json_path = pkg_row["package_json_path"]
                        if not pkg_json_path or not Path(str(pkg_json_path)).is_file():
                            self._conn.rollback()
                            raise ValueError(
                                f"Daily package intermediate files have expired for run {job.package_run_id}; "
                                "enqueue by date and scope to build a fresh package"
                            )
                self._conn.execute(
                    """
                    INSERT INTO daily_summary_jobs(
                  job_id, status, date, timezone, scope_json, package_run_id,
                  summary_run_id, provider, progress_total, progress_current,
                  progress_label, progress_json, request_json, dedupe_key, worker_id,
                  lease_until, heartbeat_at, attempt, retry_at, retry_count,
                  cancel_requested_at, error, started_at, finished_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    job.job_id,
                    job.status,
                    job.date,
                    job.timezone,
                    job.scope_json,
                    job.package_run_id,
                    job.summary_run_id,
                    job.provider,
                    int(job.progress_total),
                    int(job.progress_current),
                    job.progress_label,
                    job.progress_json,
                    job.request_json,
                    job.dedupe_key,
                    job.worker_id,
                    job.lease_until,
                    job.heartbeat_at,
                    int(job.attempt),
                    job.retry_at,
                    int(job.retry_count),
                    job.cancel_requested_at,
                    job.error,
                    started_at,
                    job.finished_at,
                    now,
                ),
                )
                self._conn.commit()
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise
        item = self.get_daily_summary_job(job.job_id)
        if item is None:
            raise ValueError("daily summary job was not persisted")
        return item

    def get_daily_summary_job(self, job_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT job_id, status, date, timezone, scope_json, package_run_id,
                       summary_run_id, provider, progress_total, progress_current,
                       progress_label, progress_json, request_json, dedupe_key, worker_id,
                       lease_until, heartbeat_at, attempt, retry_at, retry_count,
                       cancel_requested_at, error,
                       started_at, finished_at, updated_at
                FROM daily_summary_jobs
                WHERE job_id = ?
                """,
                (job_id,),
            ).fetchone()
        if row is None:
            return None
        return _summary_job_from_row(row)

    def list_daily_summary_jobs(
        self,
        *,
        job_id: str | None = None,
        status: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = """
            SELECT job_id, status, date, timezone, scope_json, package_run_id,
                   summary_run_id, provider, progress_total, progress_current,
                   progress_label, progress_json, request_json, dedupe_key, worker_id,
                   lease_until, heartbeat_at, attempt, retry_at, retry_count,
                   cancel_requested_at, error,
                   started_at, finished_at, updated_at
            FROM daily_summary_jobs
        """
        clauses: list[str] = []
        params: list[Any] = []
        if job_id:
            clauses.append("job_id = ?")
            params.append(job_id)
        if status:
            clauses.append("status = ?")
            params.append(status)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY started_at DESC LIMIT ?"
        params.append(_bounded_limit(limit, max_limit=500))
        with self._lock:
            rows = self._conn.execute(sql, tuple(params)).fetchall()
        return [_summary_job_from_row(row) for row in rows]

    def find_active_daily_summary_job(self, dedupe_key: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT job_id, status, date, timezone, scope_json, package_run_id,
                       summary_run_id, provider, progress_total, progress_current,
                       progress_label, progress_json, request_json, dedupe_key, worker_id,
                       lease_until, heartbeat_at, attempt, retry_at, retry_count,
                       cancel_requested_at, error,
                       started_at, finished_at, updated_at
                FROM daily_summary_jobs
                WHERE dedupe_key = ? AND status IN ('queued', 'running', 'cancel_requested')
                ORDER BY started_at ASC
                LIMIT 1
                """,
                (dedupe_key,),
            ).fetchone()
        return _summary_job_from_row(row) if row is not None else None

    def find_completed_daily_summary_job(self, dedupe_key: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT job_id, status, date, timezone, scope_json, package_run_id,
                       summary_run_id, provider, progress_total, progress_current,
                       progress_label, progress_json, request_json, dedupe_key, worker_id,
                       lease_until, heartbeat_at, attempt, retry_at, retry_count,
                       cancel_requested_at, error,
                       started_at, finished_at, updated_at
                FROM daily_summary_jobs
                WHERE dedupe_key = ? AND status = 'completed'
                ORDER BY finished_at DESC
                LIMIT 1
                """,
                (dedupe_key,),
            ).fetchone()
        return _summary_job_from_row(row) if row is not None else None

    def claim_daily_summary_job(
        self,
        worker_id: str,
        *,
        now: str,
        lease_until: str,
        job_id: str | None = None,
    ) -> dict[str, Any] | None:
        claimed_job_id: str | None = None
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    UPDATE daily_summary_jobs
                    SET status = 'canceled', finished_at = COALESCE(finished_at, ?),
                        updated_at = ?, worker_id = NULL, lease_until = NULL,
                        heartbeat_at = NULL, retry_at = NULL
                    WHERE status = 'cancel_requested'
                      AND (worker_id IS NULL OR lease_until IS NULL OR lease_until < ?)
                    """,
                    (now, now, now),
                )
                self._close_canceled_job_runs(now)
                job_clause = " AND job_id = ?" if job_id else ""
                params: list[Any] = [now, now]
                if job_id:
                    params.append(job_id)
                row = self._conn.execute(
                    f"""
                    SELECT job_id
                    FROM daily_summary_jobs
                    WHERE ((status = 'queued' AND (retry_at IS NULL OR retry_at <= ?))
                       OR (status = 'running' AND (lease_until IS NULL OR lease_until < ?)))
                      {job_clause}
                    ORDER BY started_at ASC
                    LIMIT 1
                    """,
                    tuple(params),
                ).fetchone()
                if row is not None:
                    claimed_job_id = str(row["job_id"])
                    self._conn.execute(
                        """
                        UPDATE daily_summary_jobs
                        SET status = 'running', worker_id = ?, lease_until = ?, heartbeat_at = ?,
                            attempt = attempt + 1, retry_at = NULL, updated_at = ?
                        WHERE job_id = ?
                        """,
                        (worker_id, lease_until, now, now, claimed_job_id),
                    )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        return self.get_daily_summary_job(claimed_job_id) if claimed_job_id else None

    def update_daily_summary_job_progress(
        self,
        job_id: str,
        worker_id: str,
        attempt: int,
        *,
        progress: dict[str, Any],
        lease_until: str | None = None,
        now: str | None = None,
        lease_seconds: float | None = None,
        package_run_id: str | None = None,
        summary_run_id: str | None = None,
        date: str | None = None,
        timezone: str | None = None,
        provider: str | None = None,
    ) -> bool:
        progress_total = int(progress.get("total") or 0)
        progress_current = int(progress.get("current") or 0)
        progress_label = str(progress.get("label") or "running")
        progress_json = json.dumps(progress, ensure_ascii=False, sort_keys=True)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now_dt = datetime.now(dt_timezone.utc)
                effective_now = now or now_dt.isoformat()
                if lease_until is not None:
                    effective_lease_until = lease_until
                elif lease_seconds is not None:
                    effective_lease_until = (now_dt + timedelta(seconds=float(lease_seconds))).isoformat()
                else:
                    raise ValueError("lease_until or lease_seconds is required")
                cur = self._conn.execute(
                    """
                    UPDATE daily_summary_jobs
                    SET date = COALESCE(?, date),
                        timezone = COALESCE(?, timezone),
                        package_run_id = COALESCE(?, package_run_id),
                        summary_run_id = COALESCE(?, summary_run_id),
                        provider = COALESCE(?, provider),
                        progress_total = ?,
                        progress_current = ?,
                        progress_label = ?,
                        progress_json = ?,
                        lease_until = ?,
                        heartbeat_at = ?,
                        updated_at = ?
                    WHERE job_id = ? AND worker_id = ? AND attempt = ?
                      AND status IN ('running', 'cancel_requested')
                      AND lease_until IS NOT NULL AND lease_until >= ?
                    """,
                    (
                        date,
                        timezone,
                        package_run_id,
                        summary_run_id,
                        provider,
                        progress_total,
                        progress_current,
                        progress_label,
                        progress_json,
                        effective_lease_until,
                        effective_now,
                        effective_now,
                        job_id,
                        worker_id,
                        int(attempt),
                        effective_now,
                    ),
                )
                self._conn.commit()
                return cur.rowcount > 0
            except Exception:
                self._conn.rollback()
                raise

    def renew_daily_summary_job_lease(
        self,
        job_id: str,
        worker_id: str,
        attempt: int,
        *,
        now: str | None = None,
        lease_until: str | None = None,
        lease_seconds: float | None = None,
    ) -> bool:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now_dt = datetime.now(dt_timezone.utc)
                effective_now = now or now_dt.isoformat()
                if lease_until is not None:
                    effective_lease_until = lease_until
                elif lease_seconds is not None:
                    effective_lease_until = (now_dt + timedelta(seconds=float(lease_seconds))).isoformat()
                else:
                    raise ValueError("lease_until or lease_seconds is required")
                cur = self._conn.execute(
                    """
                    UPDATE daily_summary_jobs
                    SET heartbeat_at = ?, lease_until = ?, updated_at = ?
                    WHERE job_id = ? AND worker_id = ? AND attempt = ?
                      AND status IN ('running', 'cancel_requested')
                      AND lease_until IS NOT NULL AND lease_until >= ?
                    """,
                    (effective_now, effective_lease_until, effective_now, job_id, worker_id, int(attempt), effective_now),
                )
                self._conn.commit()
                return cur.rowcount > 0
            except Exception:
                self._conn.rollback()
                raise

    def finish_daily_summary_job(
        self,
        job_id: str,
        worker_id: str,
        attempt: int,
        *,
        status: str,
        progress: dict[str, Any],
        now: str | None = None,
        package_run_id: str | None = None,
        summary_run_id: str | None = None,
        date: str | None = None,
        timezone: str | None = None,
        provider: str | None = None,
        error: str | None = None,
        discard_unsent_outbox: bool = False,
    ) -> bool:
        if status not in {"completed", "failed", "canceled"}:
            raise ValueError(f"Unsupported terminal daily summary job status: {status}")
        allowed = ("running",) if status == "completed" else ("running", "cancel_requested")
        placeholders = ", ".join("?" for _ in allowed)
        progress_total = int(progress.get("total") or 0)
        progress_current = int(progress.get("current") or 0)
        progress_label = str(progress.get("label") or status)
        progress_json = json.dumps(progress, ensure_ascii=False, sort_keys=True)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                effective_now = now or utc_now_iso()
                cur = self._conn.execute(
                    f"""
                    UPDATE daily_summary_jobs
                    SET status = ?,
                        date = COALESCE(?, date),
                        timezone = COALESCE(?, timezone),
                        package_run_id = COALESCE(?, package_run_id),
                        summary_run_id = COALESCE(?, summary_run_id),
                        provider = COALESCE(?, provider),
                        progress_total = ?,
                        progress_current = ?,
                        progress_label = ?,
                        progress_json = ?,
                        error = ?,
                        retry_at = NULL,
                        lease_until = NULL,
                        heartbeat_at = ?,
                        finished_at = ?,
                        updated_at = ?
                    WHERE job_id = ? AND worker_id = ? AND attempt = ?
                      AND status IN ({placeholders})
                      AND lease_until IS NOT NULL AND lease_until >= ?
                    """,
                    (
                        status,
                        date,
                        timezone,
                        package_run_id,
                        summary_run_id,
                        provider,
                        progress_total,
                        progress_current,
                        progress_label,
                        progress_json,
                        error,
                        effective_now,
                        effective_now,
                        effective_now,
                        job_id,
                        worker_id,
                        int(attempt),
                        *allowed,
                        effective_now,
                    ),
                )
                updated = cur.rowcount > 0
                if updated and discard_unsent_outbox:
                    self._conn.execute(
                        "DELETE FROM delivery_outbox WHERE job_id = ? AND status NOT IN ('sent', 'failed')",
                        (job_id,),
                    )
                if updated and status == "canceled":
                    self._close_canceled_job_runs(effective_now)
                self._conn.commit()
                return updated
            except Exception:
                self._conn.rollback()
                raise

    def daily_summary_job_cancel_requested(self, job_id: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT status, cancel_requested_at FROM daily_summary_jobs WHERE job_id = ?",
                (job_id,),
            ).fetchone()
        return bool(row and (row["status"] == "cancel_requested" or row["cancel_requested_at"]))

    def requeue_daily_summary_job(
        self,
        job_id: str,
        worker_id: str,
        attempt: int,
        *,
        now: str | None = None,
    ) -> bool:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                effective_now = now or utc_now_iso()
                cur = self._conn.execute(
                    """
                    UPDATE daily_summary_jobs
                    SET status = CASE
                          WHEN status = 'cancel_requested' OR cancel_requested_at IS NOT NULL
                          THEN 'canceled'
                          ELSE 'queued'
                        END,
                        worker_id = NULL, lease_until = NULL,
                        heartbeat_at = NULL, retry_at = NULL,
                        progress_label = CASE
                          WHEN status = 'cancel_requested' OR cancel_requested_at IS NOT NULL
                          THEN 'canceled'
                          ELSE 'queued after worker stop'
                        END,
                        finished_at = CASE
                          WHEN status = 'cancel_requested' OR cancel_requested_at IS NOT NULL
                          THEN COALESCE(finished_at, ?)
                          ELSE NULL
                        END,
                        updated_at = ?
                    WHERE job_id = ? AND worker_id = ? AND attempt = ?
                      AND status IN ('running', 'cancel_requested')
                      AND lease_until IS NOT NULL AND lease_until >= ?
                    """,
                    (effective_now, effective_now, job_id, worker_id, int(attempt), effective_now),
                )
                requeued = cur.rowcount > 0
                if requeued:
                    self._close_canceled_job_runs(effective_now)
                self._conn.commit()
                return requeued
            except Exception:
                self._conn.rollback()
                raise

    def _close_canceled_job_runs(self, now: str) -> None:
        """Drop unsent chunks and close running summaries of jobs that ended canceled."""
        self._conn.execute(
            """
            DELETE FROM delivery_outbox
            WHERE status NOT IN ('sent', 'failed')
              AND job_id IN (SELECT job_id FROM daily_summary_jobs WHERE status = 'canceled')
            """
        )
        self._conn.execute(
            """
            UPDATE daily_summary_runs
            SET status = 'canceled', progress_label = 'canceled', finished_at = COALESCE(finished_at, ?)
            WHERE status = 'running'
              AND run_id IN (
                SELECT summary_run_id FROM daily_summary_jobs
                WHERE status = 'canceled' AND summary_run_id IS NOT NULL
              )
            """,
            (now,),
        )

    def schedule_daily_summary_job_retry(
        self,
        job_id: str,
        worker_id: str,
        attempt: int,
        *,
        retry_at: str | None = None,
        retry_delay_seconds: int | None = None,
        max_retries: int,
        progress_label: str,
        progress_json: str,
        error: str | None,
        now: str | None = None,
    ) -> bool:
        if max_retries <= 0:
            return False
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now_dt = datetime.now(dt_timezone.utc)
                effective_now = now or now_dt.isoformat()
                if retry_at is not None:
                    effective_retry_at = retry_at
                elif retry_delay_seconds is not None:
                    effective_retry_at = (now_dt + timedelta(seconds=max(0, int(retry_delay_seconds)))).isoformat()
                else:
                    raise ValueError("retry_at or retry_delay_seconds is required")
                cur = self._conn.execute(
                    """
                    UPDATE daily_summary_jobs
                    SET status = 'queued', retry_at = ?, retry_count = retry_count + 1,
                        worker_id = NULL, lease_until = NULL, heartbeat_at = NULL,
                        progress_label = ?, progress_json = ?, error = ?,
                        finished_at = NULL, updated_at = ?
                    WHERE job_id = ? AND worker_id = ? AND attempt = ? AND status = 'running'
                      AND lease_until IS NOT NULL AND lease_until >= ?
                      AND cancel_requested_at IS NULL AND retry_count < ?
                    """,
                    (
                        effective_retry_at,
                        progress_label,
                        progress_json,
                        error,
                        effective_now,
                        job_id,
                        worker_id,
                        int(attempt),
                        effective_now,
                        int(max_retries),
                    ),
                )
                self._conn.commit()
                return cur.rowcount > 0
            except Exception:
                self._conn.rollback()
                raise

    def request_daily_summary_job_cancel(self, job_id: str) -> dict[str, Any] | None:
        now = utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    """
                    UPDATE daily_summary_jobs
                    SET status = 'cancel_requested',
                        cancel_requested_at = COALESCE(cancel_requested_at, ?),
                        retry_at = NULL,
                        updated_at = ?
                    WHERE job_id = ?
                      AND status IN ('queued', 'running', 'cancel_requested')
                    """,
                    (now, now, job_id),
                )
                if cur.rowcount > 0:
                    self._conn.execute(
                        "DELETE FROM delivery_outbox WHERE job_id = ? AND status NOT IN ('sent', 'failed')",
                        (job_id,),
                    )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        return self.get_daily_summary_job(job_id)

    def upsert_daily_message_point(
        self,
        point: DailyMessagePointRecord,
        *,
        commit: bool = True,
    ) -> dict[str, Any]:
        importance_score = int(point.importance_score)
        if not 1 <= importance_score <= 5:
            raise ValueError("daily message point importance_score must be between 1 and 5")
        now = point.updated_at or utc_now_iso()
        created_at = point.created_at or now
        tags_json = _json_array_text(point.tags_json, "tags_json")
        source_refs_json = _json_array_text(point.source_refs_json, "source_refs_json")
        tags_csv = point.tags_csv if point.tags_csv is not None else _tags_csv_from_json(tags_json)
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO daily_message_points(
                  point_id, run_id, package_run_id, date, timezone, source, account_id,
                  origin_id, topic_id, origin_title, message_id, occurred_at, tags_json,
                  tags_csv, content, telegram_deeplink, permalink, importance_score,
                  importance_reason, origin_important, source_refs_json, provider,
                  created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(point_id) DO UPDATE SET
                  run_id = excluded.run_id,
                  package_run_id = excluded.package_run_id,
                  date = excluded.date,
                  timezone = excluded.timezone,
                  source = excluded.source,
                  account_id = excluded.account_id,
                  origin_id = excluded.origin_id,
                  topic_id = excluded.topic_id,
                  origin_title = excluded.origin_title,
                  message_id = excluded.message_id,
                  occurred_at = excluded.occurred_at,
                  tags_json = excluded.tags_json,
                  tags_csv = excluded.tags_csv,
                  content = excluded.content,
                  telegram_deeplink = excluded.telegram_deeplink,
                  permalink = excluded.permalink,
                  importance_score = excluded.importance_score,
                  importance_reason = excluded.importance_reason,
                  origin_important = excluded.origin_important,
                  source_refs_json = excluded.source_refs_json,
                  provider = excluded.provider,
                  updated_at = excluded.updated_at
                """,
                (
                    point.point_id,
                    point.run_id,
                    point.package_run_id,
                    point.date,
                    point.timezone,
                    point.source,
                    point.account_id,
                    int(point.origin_id),
                    int(point.topic_id),
                    point.origin_title,
                    point.message_id,
                    point.occurred_at,
                    tags_json,
                    tags_csv,
                    point.content,
                    point.telegram_deeplink,
                    point.permalink,
                    importance_score,
                    point.importance_reason,
                    int(point.origin_important),
                    source_refs_json,
                    point.provider,
                    created_at,
                    now,
                ),
            )
            if commit:
                self._conn.commit()
        item = self.get_daily_message_point(point.point_id)
        if item is None:
            raise ValueError("daily message point was not persisted")
        return item

    def persist_daily_message_points(
        self,
        run_id: str,
        points: list[DailyMessagePointRecord],
    ) -> list[dict[str, Any]]:
        clean_run_id = str(run_id or "").strip()
        if not clean_run_id:
            raise ValueError("daily message point run_id is required")
        if any(point.run_id != clean_run_id for point in points):
            raise ValueError("all daily message points must belong to the replacement run_id")
        persisted: list[dict[str, Any]] = []
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute("DELETE FROM daily_message_points WHERE run_id = ?", (clean_run_id,))
                for point in points:
                    persisted.append(self.upsert_daily_message_point(point, commit=False))
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        return persisted

    def get_daily_message_point(self, point_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT p.point_id, p.run_id, p.package_run_id, p.date, p.timezone, p.source, p.account_id,
                       p.origin_id, p.topic_id, p.origin_title, p.message_id, p.occurred_at, p.tags_json,
                       p.tags_csv, p.content, p.telegram_deeplink, p.permalink, p.importance_score,
                       p.importance_reason, p.origin_important, p.source_refs_json, p.provider,
                       p.created_at, p.updated_at, r.status AS run_status,
                       (
                         SELECT j.status FROM daily_summary_jobs j
                         WHERE j.summary_run_id = p.run_id
                         ORDER BY j.updated_at DESC LIMIT 1
                       ) AS job_status
                FROM daily_message_points p
                LEFT JOIN daily_summary_runs r ON r.run_id = p.run_id
                WHERE p.point_id = ?
                """,
                (point_id,),
            ).fetchone()
        return _daily_message_point_from_row(row) if row is not None else None

    def list_daily_message_points(
        self,
        *,
        point_id: str | None = None,
        run_id: str | None = None,
        package_run_id: str | None = None,
        date: str | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        source: str | None = None,
        account_id: str | None = None,
        origin_id: int | None = None,
        topic_id: int | None = None,
        message_id: int | None = None,
        tags: list[str] | None = None,
        importance_min: int | None = None,
        importance_max: int | None = None,
        origin_important: bool | None = None,
        q: str | None = None,
        include_incomplete: bool = False,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        if importance_min is not None and not 1 <= int(importance_min) <= 5:
            raise ValueError("importance_min must be between 1 and 5")
        if importance_max is not None and not 1 <= int(importance_max) <= 5:
            raise ValueError("importance_max must be between 1 and 5")
        if importance_min is not None and importance_max is not None and int(importance_min) > int(importance_max):
            raise ValueError("importance_min must not exceed importance_max")
        sql = """
            SELECT p.point_id, p.run_id, p.package_run_id, p.date, p.timezone, p.source,
                   p.account_id, p.origin_id, p.topic_id, p.origin_title, p.message_id,
                   p.occurred_at, p.tags_json, p.tags_csv, p.content, p.telegram_deeplink,
                   p.permalink, p.importance_score, p.importance_reason, p.origin_important,
                   p.source_refs_json, p.provider, p.created_at, p.updated_at,
                   r.status AS run_status,
                   (
                     SELECT j.status FROM daily_summary_jobs j
                     WHERE j.summary_run_id = p.run_id
                     ORDER BY j.updated_at DESC LIMIT 1
                   ) AS job_status
            FROM daily_message_points p
            LEFT JOIN daily_summary_runs r ON r.run_id = p.run_id
        """
        clauses: list[str] = []
        params: list[Any] = []
        for column, value in (
            ("p.point_id", point_id),
            ("p.run_id", run_id),
            ("p.package_run_id", package_run_id),
            ("p.date", date),
            ("p.source", source),
            ("p.account_id", account_id),
            ("p.origin_id", origin_id),
            ("p.topic_id", topic_id),
            ("p.message_id", message_id),
        ):
            if value is not None and value != "":
                clauses.append(f"{column} = ?")
                params.append(value)
        if date_from:
            clauses.append("p.date >= ?")
            params.append(date_from)
        if date_to:
            clauses.append("p.date <= ?")
            params.append(date_to)
        if importance_min is not None:
            clauses.append("p.importance_score >= ?")
            params.append(int(importance_min))
        if importance_max is not None:
            clauses.append("p.importance_score <= ?")
            params.append(int(importance_max))
        if origin_important is not None:
            clauses.append("p.origin_important = ?")
            params.append(int(origin_important))
        if q:
            clauses.append(
                "(p.content LIKE ? ESCAPE '\\' OR p.origin_title LIKE ? ESCAPE '\\' "
                "OR p.importance_reason LIKE ? ESCAPE '\\')"
            )
            pattern = _like_pattern(q)
            params.extend((pattern, pattern, pattern))
        if not include_incomplete:
            clauses.append("r.status = 'completed'")
            clauses.append(
                "NOT EXISTS (SELECT 1 FROM daily_summary_jobs hidden_job "
                "WHERE hidden_job.summary_run_id = p.run_id AND hidden_job.status != 'completed')"
            )
        for tag in {_normalize_tag(item) for item in (tags or []) if _normalize_tag(item)}:
            clauses.append(
                "EXISTS (SELECT 1 FROM json_each(p.tags_json) point_tag "
                "WHERE lower(trim(CAST(point_tag.value AS TEXT))) = ?)"
            )
            params.append(tag)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY p.date DESC, p.occurred_at DESC, p.point_id DESC LIMIT ? OFFSET ?"
        params.append(_bounded_limit(limit, max_limit=1000))
        params.append(max(0, int(offset)))
        with self._lock:
            rows = self._conn.execute(sql, tuple(params)).fetchall()
        return [_daily_message_point_from_row(row) for row in rows]

    def upsert_daily_summary_record(
        self,
        record: DailySummaryRecord,
        *,
        commit: bool = True,
    ) -> dict[str, Any]:
        now = record.updated_at or utc_now_iso()
        created_at = record.created_at or now
        content_length = record.content_length or len(record.content_md)
        tags_csv = record.tags_csv if record.tags_csv is not None else _tags_csv_from_json(record.tags_json)
        record_type = _summary_record_type(record.record_type, record.content_json)
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO daily_summary_records(
                  summary_id, run_id, package_run_id, date, timezone, scope_json,
                  tags_json, tags_csv, important, record_type, provider, title, content_md, content_json,
                  summary_path, origin_count, group_count, image_count, content_length,
                  deleted_at, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(summary_id) DO UPDATE SET
                  run_id = excluded.run_id,
                  package_run_id = excluded.package_run_id,
                  date = excluded.date,
                  timezone = excluded.timezone,
                  scope_json = excluded.scope_json,
                  tags_json = excluded.tags_json,
                  tags_csv = excluded.tags_csv,
                  important = excluded.important,
                  record_type = excluded.record_type,
                  provider = excluded.provider,
                  title = excluded.title,
                  content_md = excluded.content_md,
                  content_json = excluded.content_json,
                  summary_path = excluded.summary_path,
                  origin_count = excluded.origin_count,
                  group_count = excluded.group_count,
                  image_count = excluded.image_count,
                  content_length = excluded.content_length,
                  deleted_at = excluded.deleted_at,
                  updated_at = excluded.updated_at
                """,
                (
                    record.summary_id,
                    record.run_id,
                    record.package_run_id,
                    record.date,
                    record.timezone,
                    record.scope_json,
                    record.tags_json,
                    tags_csv,
                    int(record.important),
                    record_type,
                    record.provider,
                    record.title,
                    record.content_md,
                    record.content_json,
                    record.summary_path,
                    int(record.origin_count),
                    int(record.group_count),
                    int(record.image_count),
                    int(content_length),
                    record.deleted_at,
                    created_at,
                    now,
                ),
            )
            if commit:
                self._conn.commit()
        item = self.get_daily_summary_record(summary_id=record.summary_id, include_deleted=True)
        if item is None:
            raise ValueError("daily summary record was not persisted")
        return item

    def _insert_outbox_items(self, outbox_items: list[dict[str, Any]] | None) -> None:
        if not outbox_items:
            return
        run_ids = sorted({str(item["summary_run_id"]) for item in outbox_items})
        job_ids = sorted({str(item["job_id"]) for item in outbox_items if item.get("job_id")})
        legacy_runs: set[str] = set()
        legacy_jobs: set[str] = set()
        if run_ids:
            rows = self._conn.execute(
                f"""
                SELECT DISTINCT summary_run_id FROM delivery_outbox
                WHERE content_kind = 'summary'
                  AND summary_run_id IN ({', '.join('?' for _ in run_ids)})
                """,
                tuple(run_ids),
            ).fetchall()
            legacy_runs = {str(row["summary_run_id"]) for row in rows}
        if job_ids:
            rows = self._conn.execute(
                f"""
                SELECT DISTINCT job_id FROM delivery_outbox
                WHERE content_kind = 'summary'
                  AND job_id IN ({', '.join('?' for _ in job_ids)})
                """,
                tuple(job_ids),
            ).fetchall()
            legacy_jobs = {str(row["job_id"]) for row in rows if row["job_id"] is not None}
        for item in outbox_items:
            run_id = str(item["summary_run_id"])
            job_id = str(item["job_id"]) if item.get("job_id") else None
            content_kind = str(item.get("content_kind") or "summary")
            if content_kind != "summary" and (run_id in legacy_runs or (job_id is not None and job_id in legacy_jobs)):
                continue
            outbox_id = str(item.get("outbox_id") or f"out_{uuid.uuid4().hex[:16]}")
            send_random_id = (
                int(item["send_random_id"])
                if item.get("send_random_id") is not None
                else outbox_send_random_id(outbox_id)
            )
            now = str(item.get("created_at") or utc_now_iso())
            self._conn.execute(
                """
                INSERT INTO delivery_outbox(
                  outbox_id, summary_run_id, job_id, account_id, origin_id, topic_id,
                  content_kind, chunk_index, chunk_count, content, status, attempts,
                  claim_token, send_random_id, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', 0, 0, ?, ?, ?)
                ON CONFLICT(summary_run_id, account_id, origin_id, topic_id, content_kind, chunk_index)
                DO NOTHING
                """,
                (
                    outbox_id,
                    run_id,
                    job_id,
                    str(item["account_id"]),
                    int(item["origin_id"]),
                    int(item.get("topic_id") or 0),
                    content_kind,
                    int(item["chunk_index"]),
                    int(item["chunk_count"]),
                    str(item["content"]),
                    send_random_id,
                    now,
                    now,
                ),
            )

    def list_legacy_delivery_outbox(
        self,
        *,
        summary_run_id: str | None = None,
        job_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return pre-v20 ('summary') outbox rows associated with a summary run or job."""
        match_clauses: list[str] = []
        params: list[Any] = []
        if summary_run_id:
            match_clauses.append("summary_run_id = ?")
            params.append(summary_run_id)
        if job_id:
            match_clauses.append("job_id = ?")
            params.append(job_id)
        if not match_clauses:
            return []
        with self._lock:
            rows = self._conn.execute(
                f"""
                SELECT * FROM delivery_outbox
                WHERE content_kind = 'summary'
                  AND ({' OR '.join(match_clauses)})
                ORDER BY created_at, chunk_index
                """,
                tuple(params),
            ).fetchall()
        return [dict(row) for row in rows]

    def publish_daily_summary(
        self,
        summary_run: DailySummaryRunRecord,
        records: list[DailySummaryRecord],
        outbox_items: list[dict[str, Any]] | None = None,
        *,
        message_points: list[DailyMessagePointRecord] | None = None,
        job_owner: tuple[str, str, int] | None = None,
        now: str | None = None,
    ) -> dict[str, Any] | None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                effective_now = now or utc_now_iso()
                if job_owner is not None:
                    job_id, worker_id, attempt = job_owner
                    owner = self._conn.execute(
                        """
                        SELECT 1 FROM daily_summary_jobs
                        WHERE job_id = ? AND worker_id = ? AND attempt = ?
                          AND status = 'running'
                          AND lease_until IS NOT NULL AND lease_until >= ?
                        """,
                        (job_id, worker_id, int(attempt), effective_now),
                    ).fetchone()
                    if owner is None:
                        self._conn.rollback()
                        return None
                self._execute_upsert_daily_summary_run(summary_run)
                for record in records:
                    self.upsert_daily_summary_record(record, commit=False)
                if message_points is not None:
                    if any(point.run_id != summary_run.run_id for point in message_points):
                        raise ValueError("all daily message points must belong to the published summary run")
                    self._conn.execute("DELETE FROM daily_message_points WHERE run_id = ?", (summary_run.run_id,))
                    for point in message_points:
                        self.upsert_daily_message_point(point, commit=False)
                self._insert_outbox_items(outbox_items)
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        return self.get_daily_summary_run(summary_run.run_id)

    def persist_daily_summary_batch(
        self,
        records: list[DailySummaryRecord],
        outbox_items: list[dict[str, Any]] | None = None,
        message_points: list[DailyMessagePointRecord] | None = None,
    ) -> list[dict[str, Any]]:
        persisted: list[dict[str, Any]] = []
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                for record in records:
                    persisted.append(self.upsert_daily_summary_record(record, commit=False))
                if message_points is not None:
                    point_run_ids = {point.run_id for point in message_points}
                    if not point_run_ids:
                        point_run_ids = {record.run_id for record in records}
                    if len(point_run_ids) != 1:
                        raise ValueError("daily message point batch must belong to exactly one run_id")
                    point_run_id = next(iter(point_run_ids))
                    if any(point.run_id != point_run_id for point in message_points):
                        raise ValueError("all daily message points must belong to the replacement run_id")
                    self._conn.execute("DELETE FROM daily_message_points WHERE run_id = ?", (point_run_id,))
                    for point in message_points:
                        self.upsert_daily_message_point(point, commit=False)
                self._insert_outbox_items(outbox_items)
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        return persisted

    def discard_unsent_delivery_outbox(
        self,
        *,
        job_id: str | None = None,
        summary_run_id: str | None = None,
    ) -> int:
        clauses = ["status NOT IN ('sent', 'failed')"]
        params: list[Any] = []
        if job_id:
            clauses.append("job_id = ?")
            params.append(job_id)
        if summary_run_id:
            clauses.append("summary_run_id = ?")
            params.append(summary_run_id)
        if len(clauses) == 1:
            raise ValueError("job_id or summary_run_id is required to discard delivery outbox rows")
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM delivery_outbox WHERE " + " AND ".join(clauses),
                tuple(params),
            )
            self._conn.commit()
            return max(cur.rowcount, 0)

    def list_delivery_outbox(
        self,
        *,
        summary_run_id: str | None = None,
        job_id: str | None = None,
        status: str | None = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM delivery_outbox"
        clauses: list[str] = []
        params: list[Any] = []
        if summary_run_id and job_id:
            clauses.append("(summary_run_id = ? OR job_id = ?)")
            params.extend([summary_run_id, job_id])
        elif summary_run_id:
            clauses.append("summary_run_id = ?")
            params.append(summary_run_id)
        elif job_id:
            clauses.append("job_id = ?")
            params.append(job_id)
        if status:
            clauses.append("status = ?")
            params.append(status)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY created_at, content_kind, chunk_index LIMIT ?"
        params.append(_bounded_limit(limit, max_limit=2000))
        with self._lock:
            rows = self._conn.execute(sql, tuple(params)).fetchall()
        return [dict(row) for row in rows]

    def reset_retry_backoff_for_summary(
        self,
        summary_run_id: str | None = None,
        *,
        job_id: str | None = None,
    ) -> int:
        """Clear retry backoff timestamps for one summary run or job so standalone recovery retries immediately."""
        match_clauses: list[str] = []
        params: list[Any] = []
        if summary_run_id:
            match_clauses.append("summary_run_id = ?")
            params.append(summary_run_id)
        if job_id:
            match_clauses.append("job_id = ?")
            params.append(job_id)
        if not match_clauses:
            return 0
        with self._lock:
            cur = self._conn.execute(
                f"""
                UPDATE delivery_outbox
                SET next_attempt_at = NULL
                WHERE status = 'retry' AND ({' OR '.join(match_clauses)})
                """,
                tuple(params),
            )
            self._conn.commit()
            return max(cur.rowcount, 0)

    def claim_delivery_outbox(
        self,
        *,
        now: str | None = None,
        stale_before: str | None = None,
        stale_seconds: float = 300.0,
        summary_run_id: str | None = None,
        job_id: str | None = None,
        job_owner: tuple[str, str, int] | None = None,
    ) -> dict[str, Any] | None:
        claimed: dict[str, Any] | None = None
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now_dt = datetime.now(dt_timezone.utc)
                effective_now = now or now_dt.isoformat()
                effective_stale_before = (
                    stale_before
                    if stale_before is not None
                    else (now_dt - timedelta(seconds=float(stale_seconds))).isoformat()
                )
                if job_owner is not None:
                    owner_job_id, worker_id, attempt = job_owner
                    owner = self._conn.execute(
                        """
                        SELECT 1 FROM daily_summary_jobs
                        WHERE job_id = ? AND worker_id = ? AND attempt = ?
                          AND status = 'running'
                          AND lease_until IS NOT NULL AND lease_until >= ?
                        """,
                        (owner_job_id, worker_id, int(attempt), effective_now),
                    ).fetchone()
                    if owner is None:
                        self._conn.rollback()
                        return None
                clauses = [
                    "(o.status IN ('pending', 'retry') AND (o.next_attempt_at IS NULL OR o.next_attempt_at <= ?))",
                    "(o.status = 'sending' AND o.updated_at < ?)",
                ]
                params: list[Any] = [effective_now, effective_stale_before]
                scope_clause = ""
                if summary_run_id and job_id:
                    scope_clause = " AND (o.summary_run_id = ? OR o.job_id = ?)"
                    params.extend([summary_run_id, job_id])
                elif summary_run_id:
                    scope_clause = " AND o.summary_run_id = ?"
                    params.append(summary_run_id)
                elif job_id:
                    scope_clause = " AND o.job_id = ?"
                    params.append(job_id)
                row = self._conn.execute(
                    f"""
                    SELECT o.outbox_id
                    FROM delivery_outbox o
                    WHERE ({' OR '.join(clauses)}){scope_clause}
                      AND NOT EXISTS (
                        SELECT 1 FROM delivery_outbox previous
                        WHERE previous.summary_run_id = o.summary_run_id
                          AND previous.account_id = o.account_id
                          AND previous.origin_id = o.origin_id
                          AND previous.topic_id = o.topic_id
                          AND previous.content_kind = o.content_kind
                          AND previous.chunk_index < o.chunk_index
                          AND previous.status != 'sent'
                      )
                    ORDER BY o.created_at, o.content_kind, o.chunk_index
                    LIMIT 1
                    """,
                    tuple(params),
                ).fetchone()
                if row is not None:
                    outbox_id = str(row["outbox_id"])
                    self._conn.execute(
                        """
                        UPDATE delivery_outbox
                        SET status = 'sending',
                            attempts = attempts + 1,
                            claim_token = claim_token + 1,
                            updated_at = ?
                        WHERE outbox_id = ?
                        """,
                        (effective_now, outbox_id),
                    )
                    claimed_row = self._conn.execute(
                        "SELECT * FROM delivery_outbox WHERE outbox_id = ?",
                        (outbox_id,),
                    ).fetchone()
                    if claimed_row is not None:
                        claimed = dict(claimed_row)
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        return claimed

    def complete_delivery_outbox(
        self,
        outbox_id: str,
        *,
        message_id: int | None,
        now: str,
        expected_claim_token: int,
    ) -> bool:
        with self._lock:
            cur = self._conn.execute(
                """
                UPDATE delivery_outbox
                SET status = 'sent', message_id = ?, last_error = NULL,
                    next_attempt_at = NULL, sent_at = ?, updated_at = ?
                WHERE outbox_id = ? AND status = 'sending' AND claim_token = ?
                """,
                (message_id, now, now, outbox_id, int(expected_claim_token)),
            )
            self._conn.commit()
            return cur.rowcount > 0

    def retry_delivery_outbox(
        self,
        outbox_id: str,
        *,
        error: str,
        next_attempt_at: str,
        now: str,
        expected_claim_token: int,
        preserve_attempt_budget: bool = False,
    ) -> bool:
        attempt_expr = "MAX(0, attempts - 1)" if preserve_attempt_budget else "attempts"
        with self._lock:
            cur = self._conn.execute(
                f"""
                UPDATE delivery_outbox
                SET status = 'retry', attempts = {attempt_expr}, last_error = ?,
                    next_attempt_at = ?, updated_at = ?
                WHERE outbox_id = ? AND status = 'sending' AND claim_token = ?
                """,
                (error, next_attempt_at, now, outbox_id, int(expected_claim_token)),
            )
            self._conn.commit()
            return cur.rowcount > 0

    def release_delivery_outbox(
        self,
        outbox_id: str,
        *,
        error: str,
        now: str,
        expected_claim_token: int,
    ) -> bool:
        """Return a chunk interrupted by shutdown to retry without spending an attempt or reusing its claim token."""
        with self._lock:
            cur = self._conn.execute(
                """
                UPDATE delivery_outbox
                SET status = 'retry', attempts = MAX(0, attempts - 1), last_error = ?,
                    next_attempt_at = NULL, updated_at = ?
                WHERE outbox_id = ? AND status = 'sending' AND claim_token = ?
                """,
                (error, now, outbox_id, int(expected_claim_token)),
            )
            self._conn.commit()
            return cur.rowcount > 0

    def fail_delivery_outbox(
        self,
        outbox_id: str,
        *,
        error: str,
        now: str,
        expected_claim_token: int,
    ) -> bool:
        """Mark a chunk and all remaining unsent chunks of the same report as failed."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    """
                    SELECT summary_run_id, account_id, origin_id, topic_id, content_kind, chunk_index
                    FROM delivery_outbox
                    WHERE outbox_id = ? AND status = 'sending' AND claim_token = ?
                    """,
                    (outbox_id, int(expected_claim_token)),
                ).fetchone()
                if row is None:
                    self._conn.rollback()
                    return False
                self._conn.execute(
                    """
                    UPDATE delivery_outbox
                    SET status = 'failed', last_error = ?, next_attempt_at = NULL, updated_at = ?
                    WHERE summary_run_id = ?
                      AND account_id = ?
                      AND origin_id = ?
                      AND topic_id = ?
                      AND content_kind = ?
                      AND chunk_index >= ?
                      AND status != 'sent'
                    """,
                    (
                        error,
                        now,
                        row["summary_run_id"],
                        row["account_id"],
                        row["origin_id"],
                        row["topic_id"],
                        row["content_kind"],
                        row["chunk_index"],
                    ),
                )
                self._conn.commit()
                return True
            except Exception:
                self._conn.rollback()
                raise

    def get_daily_summary_record(
        self,
        *,
        summary_id: str | None = None,
        run_id: str | None = None,
        record_type: str | None = None,
        include_deleted: bool = False,
    ) -> dict[str, Any] | None:
        clauses: list[str] = []
        params: list[Any] = []
        if summary_id:
            clauses.append("summary_id = ?")
            params.append(summary_id)
        if run_id:
            clauses.append("run_id = ?")
            params.append(run_id)
        if record_type:
            clauses.append("record_type = ?")
            params.append(record_type)
        if not clauses:
            return None
        if not include_deleted:
            clauses.append("deleted_at IS NULL")
        with self._lock:
            row = self._conn.execute(
                """
                SELECT summary_id, run_id, package_run_id, date, timezone, scope_json,
                       tags_json, tags_csv, important, record_type, provider, title, content_md, content_json,
                       summary_path, origin_count, group_count, image_count, content_length,
                       deleted_at, created_at, updated_at
                FROM daily_summary_records
                WHERE """ + " AND ".join(clauses) + """
                ORDER BY created_at DESC, summary_id DESC
                LIMIT 1
                """,
                tuple(params),
            ).fetchone()
        if row is None:
            return None
        return _summary_record_from_row(row, include_content=True)

    def list_daily_summary_records(
        self,
        *,
        summary_id: str | None = None,
        run_id: str | None = None,
        package_run_id: str | None = None,
        date: str | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        provider: str | None = None,
        record_type: str | None = None,
        important: bool | None = None,
        tags: list[str] | None = None,
        q: str | None = None,
        include_deleted: bool = False,
        deleted: bool | None = None,
        include_content: bool = False,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = """
            SELECT summary_id, run_id, package_run_id, date, timezone, scope_json,
                   tags_json, tags_csv, important, record_type, provider, title, content_md, content_json,
                   summary_path, origin_count, group_count, image_count, content_length,
                   deleted_at, created_at, updated_at
            FROM daily_summary_records
        """
        clauses: list[str] = []
        params: list[Any] = []
        if summary_id:
            clauses.append("summary_id = ?")
            params.append(summary_id)
        if run_id:
            clauses.append("run_id = ?")
            params.append(run_id)
        if package_run_id:
            clauses.append("package_run_id = ?")
            params.append(package_run_id)
        if date:
            clauses.append("date = ?")
            params.append(date)
        if date_from:
            clauses.append("date >= ?")
            params.append(date_from)
        if date_to:
            clauses.append("date <= ?")
            params.append(date_to)
        if provider:
            clauses.append("provider = ?")
            params.append(provider)
        if record_type:
            clauses.append("record_type = ?")
            params.append(record_type)
        if important is not None:
            clauses.append("important = ?")
            params.append(int(important))
        if q:
            clauses.append("(title LIKE ? ESCAPE '\\' OR content_md LIKE ? ESCAPE '\\')")
            params.extend((_like_pattern(q), _like_pattern(q)))
        if deleted is not None:
            clauses.append("deleted_at IS NOT NULL" if deleted else "deleted_at IS NULL")
        elif not include_deleted:
            clauses.append("deleted_at IS NULL")
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY created_at DESC LIMIT ?"
        requested_limit = _bounded_limit(limit, max_limit=500)
        params.append(500 if tags else requested_limit)
        with self._lock:
            rows = self._conn.execute(sql, tuple(params)).fetchall()
        required_tags = {_normalize_tag(tag) for tag in (tags or []) if _normalize_tag(tag)}
        items: list[dict[str, Any]] = []
        for row in rows:
            item = _summary_record_from_row(row, include_content=include_content)
            if required_tags:
                item_tags = {_normalize_tag(tag) for tag in item.get("tags") or []}
                if not required_tags.issubset(item_tags):
                    continue
            items.append(item)
            if len(items) >= requested_limit:
                break
        return items

    def set_daily_summary_records_deleted(self, summary_ids: list[str], deleted: bool = True) -> int:
        clean_ids: list[str] = []
        seen: set[str] = set()
        for item in summary_ids:
            summary_id = str(item or "").strip()
            if not summary_id or summary_id in seen:
                continue
            seen.add(summary_id)
            clean_ids.append(summary_id)
        if not clean_ids:
            return 0
        placeholders = ",".join("?" for _ in clean_ids)
        deleted_at = utc_now_iso() if deleted else None
        with self._lock:
            cur = self._conn.execute(
                f"""
                UPDATE daily_summary_records
                SET deleted_at = ?, updated_at = ?
                WHERE summary_id IN ({placeholders})
                """,
                (deleted_at, utc_now_iso(), *clean_ids),
            )
            self._conn.commit()
            return max(cur.rowcount, 0)


def _summary_record_from_row(row: sqlite3.Row, *, include_content: bool) -> dict[str, Any]:
    data = _row_to_dict(row, json_fields={"scope_json", "tags_json", "content_json"}, bool_fields={"important"})
    data["scope"] = data.pop("scope_json") or {}
    data["tags"] = data.pop("tags_json") or []
    if not data.get("tags_csv"):
        data["tags_csv"] = ",".join(str(tag) for tag in data["tags"])
    content = str(data.get("content_md") or "")
    data["content_preview"] = content[:240]
    data["content_length"] = int(data.get("content_length") or len(content))
    data["deleted"] = bool(data.get("deleted_at"))
    if not include_content:
        data.pop("content_md", None)
        data.pop("content_json", None)
    return data


def _daily_message_point_from_row(row: sqlite3.Row) -> dict[str, Any]:
    data = _row_to_dict(
        row,
        json_fields={"tags_json", "source_refs_json"},
        bool_fields={"origin_important"},
    )
    data["tags"] = data.pop("tags_json") or []
    data["source_refs"] = data.pop("source_refs_json") or []
    if not data.get("tags_csv"):
        data["tags_csv"] = ",".join(str(tag) for tag in data["tags"])
    return data


def _summary_job_from_row(row: sqlite3.Row) -> dict[str, Any]:
    data = _row_to_dict(row, json_fields={"scope_json", "progress_json", "request_json"})
    data["scope"] = data.pop("scope_json") or {}
    data["progress"] = data.pop("progress_json") or {}
    data["request"] = data.pop("request_json") or {}
    return data


def _tags_csv_from_json(tags_json: str | None) -> str | None:
    if not tags_json:
        return None
    try:
        value = json.loads(tags_json)
    except json.JSONDecodeError:
        return None
    if not isinstance(value, list):
        return None
    return ",".join(str(tag).strip() for tag in value if str(tag).strip())


def _json_array_text(value: str | None, field: str) -> str:
    if not value:
        return "[]"
    try:
        payload = json.loads(value)
    except json.JSONDecodeError as exc:
        raise ValueError(f"daily message point {field} must be valid JSON") from exc
    if not isinstance(payload, list):
        raise ValueError(f"daily message point {field} must be a JSON array")
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


def _summary_record_type(record_type: str | None, content_json: str | None) -> str:
    normalized = str(record_type or "").strip()
    if normalized and normalized != "summary":
        return normalized
    if content_json:
        try:
            payload = json.loads(content_json)
        except json.JSONDecodeError:
            payload = None
        if isinstance(payload, dict):
            derived = str(payload.get("record_type") or "").strip()
            if derived:
                return derived
    return normalized or "summary"


def _normalize_tag(tag: Any) -> str:
    return str(tag or "").strip().lower()
