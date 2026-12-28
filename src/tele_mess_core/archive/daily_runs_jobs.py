from __future__ import annotations

from datetime import datetime, timedelta, timezone as dt_timezone
import json
from pathlib import Path
from typing import (
    Any,
    Iterable,
)

try:
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]

from tele_mess_core.models import (
    DEFAULT_TIMEZONE,
    DailyPackageRunRecord,
    DailyPackageScheduleRecord,
    DailySummaryDeliveryRecord,
    DailySummaryJobRecord,
    DailySummaryRunRecord,
    utc_now_iso,
)
from tele_mess_core.archive.base import (
    _bounded_limit,
    _row_to_dict,
)
from tele_mess_core.archive.daily_records_outbox import _summary_job_from_row


class DailyRunsJobsMixin:
    """Daily package schedules/runs and Codex summary job/lease lifecycle."""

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
