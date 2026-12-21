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
from tele_mess_core.archive.base import _row_to_dict

_RACY_MTIME_WINDOW_NS = 50_000_000


class MediaCleanupMixin:
    """Media pending-path/staging-dir cleanup, stale lease fencing, and retained package.json reference cache."""

    def prime_package_json_media_refs_cache(
        self,
        pkg_json: Path,
        *,
        mtime_ns: int,
        size: int,
        refs: Iterable[str],
    ) -> None:
        resolved = pkg_json.expanduser().resolve()
        with self._state_lock:
            self._pkg_media_refs_cache[resolved] = (int(mtime_ns), int(size), frozenset(refs))

    def _discover_daily_root_package_jsons(self, daily_root: Path) -> set[Path]:
        resolved_root = daily_root.expanduser().resolve()
        if not resolved_root.is_dir():
            with self._state_lock:
                self._pkg_dir_walk_cache.pop(resolved_root, None)
            return set()
        with self._state_lock:
            cached = self._pkg_dir_walk_cache.get(resolved_root)
        now_ns = time.time_ns()
        if cached is not None:
            dir_mtimes, cached_files = cached
            unchanged = bool(dir_mtimes)
            for dpath, expected_mtime in dir_mtimes.items():
                if expected_mtime + _RACY_MTIME_WINDOW_NS >= now_ns:
                    unchanged = False
                    break
                try:
                    cur_st = dpath.stat()
                except OSError:
                    unchanged = False
                    break
                if int(cur_st.st_mtime_ns) != expected_mtime:
                    unchanged = False
                    break
            if unchanged:
                return set(cached_files)

        new_dir_mtimes: dict[Path, int] = {}
        found_files: set[Path] = set()
        for dirpath, dirnames, filenames in os.walk(resolved_root, followlinks=False):
            dirnames[:] = [d for d in dirnames if d != ".quarantine"]
            dpath = Path(dirpath)
            try:
                dst = dpath.stat()
            except OSError:
                continue
            new_dir_mtimes[dpath] = int(dst.st_mtime_ns)
            if "package.json" in filenames:
                found_files.add((dpath / "package.json").resolve())
        frozen_found = frozenset(found_files)
        with self._state_lock:
            self._pkg_dir_walk_cache[resolved_root] = (new_dir_mtimes, frozen_found)
        return found_files

    def _collect_package_json_media_refs_cached(self, pkg_json: Path) -> tuple[frozenset[str], str | None]:
        resolved = pkg_json.expanduser().resolve()
        try:
            st = resolved.stat()
        except FileNotFoundError:
            with self._state_lock:
                self._pkg_media_refs_cache.pop(resolved, None)
            return frozenset(), None
        except OSError as exc:
            return frozenset(), str(exc)
        mtime_ns = int(st.st_mtime_ns)
        size = int(st.st_size)
        now_ns = time.time_ns()
        with self._state_lock:
            cached = self._pkg_media_refs_cache.get(resolved)
        if (
            cached is not None
            and cached[0] == mtime_ns
            and cached[1] == size
            and mtime_ns + _RACY_MTIME_WINDOW_NS < now_ns
        ):
            return cached[2], None
        from tele_mess_core.archive import store as _store_mod
        refs, err = _store_mod.collect_package_json_media_refs(resolved)
        if err is not None:
            return frozenset(), err
        frozen = frozenset(refs)
        with self._state_lock:
            self._pkg_media_refs_cache[resolved] = (mtime_ns, size, frozen)
        return frozen, None

    def _retained_daily_package_protected_paths_unlocked(
        self,
        candidates: list[str],
        *,
        extra_daily_roots: Iterable[Path] = (),
    ) -> tuple[set[str], bool]:
        if not candidates:
            return set(), False
        resolved_to_raw: dict[str, set[str]] = {}
        for raw in candidates:
            resolved_to_raw.setdefault(str(Path(raw).expanduser().resolve()), set()).add(raw)

        pkg_files: set[Path] = set()
        if self._has_table("daily_package_runs"):
            rows = self._conn.execute(
                "SELECT DISTINCT package_json_path, output_dir FROM daily_package_runs WHERE package_json_path IS NOT NULL OR output_dir IS NOT NULL"
            ).fetchall()
            for r in rows:
                if r[0]:
                    p = Path(str(r[0])).expanduser().resolve()
                    if p.exists():
                        pkg_files.add(p)
                if r[1]:
                    out_pkg = (Path(str(r[1])).expanduser().resolve() / "package.json").resolve()
                    if out_pkg.exists():
                        pkg_files.add(out_pkg)
        daily_roots: list[Path] = []
        if not self._is_memory:
            daily_roots.append((self.database_path.expanduser().resolve().parent / "daily-packages").resolve())
        for extra in extra_daily_roots:
            resolved_extra = Path(extra).expanduser().resolve()
            if resolved_extra not in daily_roots:
                daily_roots.append(resolved_extra)
        for root in daily_roots:
            pkg_files.update(self._discover_daily_root_package_jsons(root))

        protected_raw: set[str] = set()
        for pkg_json in pkg_files:
            refs, err = self._collect_package_json_media_refs_cached(pkg_json)
            if err is not None:
                # Never unlink or forget candidates when an active/retained package.json is unreadable.
                return set(), True
            for ref in refs:
                if ref in resolved_to_raw:
                    protected_raw.update(resolved_to_raw[ref])
        return protected_raw, False

    def cleanup_media_download_pending_path(
        self,
        job_id: str,
        *,
        expected_claim_token: int,
        require_downloading: bool = True,
        stale_seconds: float | None = None,
        expected_generation: int | None = None,
        is_external_protected: Callable[[str], bool] | None = None,
    ) -> tuple[bool, str | None]:
        """Unlink uncommitted/superseded pending_file_path(s) and clear SQLite only once removal is confirmed.

        Paths currently referenced in `media_files` or by a retained daily `package.json` are
        left untouched on disk and cleared from `pending_file_path`.
        """
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now_dt = datetime.now(dt_timezone.utc)
                row = self._conn.execute(
                    """
                    SELECT source, account_id, status, claim_token, updated_at, pending_file_path, error_code
                    FROM media_download_jobs
                    WHERE job_id = ? AND claim_token = ?
                    """,
                    (job_id, int(expected_claim_token)),
                ).fetchone()
                if row is None or not row["pending_file_path"]:
                    self._conn.rollback()
                    return True, None
                if expected_generation is not None and not self._account_generation_matches_unlocked(
                    str(row["source"]),
                    str(row["account_id"]),
                    expected_generation,
                ):
                    self._conn.rollback()
                    return True, None
                status = str(row["status"])
                error_code = str(row["error_code"] or "")
                if require_downloading:
                    if status != "downloading":
                        self._conn.rollback()
                        return True, None
                elif status == "downloading":
                    if stale_seconds is None:
                        self._conn.rollback()
                        return True, None
                    stale_before = (now_dt - timedelta(seconds=max(0.0, float(stale_seconds)))).isoformat()
                    if str(row["updated_at"]) > stale_before:
                        self._conn.rollback()
                        return True, None

                candidates = _parse_pending_paths(str(row["pending_file_path"]))
                pkg_protected, has_unreadable_pkg = self._retained_daily_package_protected_paths_unlocked(candidates)
                if has_unreadable_pkg:
                    self._conn.rollback()
                    return False, None
                active_pkg_build = self._has_active_daily_package_run_unlocked()
                still_pending: list[str] = []
                first_unlinked: str | None = None
                for candidate in candidates:
                    if (
                        self._media_file_path_referenced_unlocked(candidate)
                        or candidate in pkg_protected
                        or (is_external_protected is not None and is_external_protected(candidate))
                    ):
                        continue
                    if active_pkg_build:
                        still_pending.append(candidate)
                        continue
                    if _unlink_file_confirmed(candidate):
                        if first_unlinked is None:
                            first_unlinked = candidate
                    else:
                        still_pending.append(candidate)

                if still_pending and len(still_pending) == len(candidates):
                    self._conn.rollback()
                    return False, None

                next_pending_val = _encode_pending_paths(still_pending)
                if next_pending_val is None and status == "canceled" and error_code == "account_deleted":
                    self._conn.execute(
                        """
                        DELETE FROM media_download_jobs
                        WHERE job_id = ? AND claim_token = ?
                        """,
                        (job_id, int(expected_claim_token)),
                    )
                else:
                    self._conn.execute(
                        """
                        UPDATE media_download_jobs
                        SET pending_file_path = ?
                        WHERE job_id = ? AND claim_token = ?
                        """,
                        (next_pending_val, job_id, int(expected_claim_token)),
                    )
                self._conn.commit()
                return (next_pending_val is None), first_unlinked
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def fence_stale_media_download_claim(
        self,
        job_id: str,
        *,
        expected_claim_token: int,
        stale_seconds: float = 300.0,
        source: str | None = None,
        account_id: str | None = None,
        allow_fencing_downloading: bool = True,
        expected_generation: int | None = None,
        require_account_deleted: bool = False,
    ) -> bool:
        """Atomically verify or invalidate a claim before deleting its staging directory.

        Returns True only when the job no longer exists, is not downloading (for the
        matching source/account), has advanced past `expected_claim_token`, or was stale
        and has now been fenced in SQLite.
        """
        with self._lock:
            if (
                expected_generation is not None
                and source is not None
                and account_id is not None
                and not self._account_generation_matches_unlocked(source, account_id, expected_generation)
            ):
                return False
            if (
                require_account_deleted
                and source is not None
                and account_id is not None
                and self._conn.execute(
                    "SELECT 1 FROM accounts WHERE source = ? AND account_id = ? LIMIT 1",
                    (source, account_id),
                ).fetchone()
                is not None
            ):
                return False
            now_dt = datetime.now(dt_timezone.utc)
            stale_before = (
                now_dt - timedelta(seconds=max(0.0, float(stale_seconds)))
            ).isoformat()
            # Lock-free read fast-path avoids write-lock contention for live or already-finished claims.
            quick = self._conn.execute(
                """
                SELECT source, account_id, status, claim_token, updated_at
                FROM media_download_jobs
                WHERE job_id = ?
                """,
                (job_id,),
            ).fetchone()
            if quick is None:
                return True
            if source is not None and str(quick["source"]) != source:
                return False
            if account_id is not None and str(quick["account_id"]) != account_id:
                return False
            quick_status = str(quick["status"])
            quick_token = int(quick["claim_token"])
            if quick_status != "downloading" or quick_token > int(expected_claim_token):
                return True
            if (
                not allow_fencing_downloading
                or quick_token < int(expected_claim_token)
                or str(quick["updated_at"]) > stale_before
            ):
                return False

            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if (
                    expected_generation is not None
                    and source is not None
                    and account_id is not None
                    and not self._account_generation_matches_unlocked(source, account_id, expected_generation)
                ):
                    self._conn.rollback()
                    return False
                if (
                    require_account_deleted
                    and source is not None
                    and account_id is not None
                    and self._conn.execute(
                        "SELECT 1 FROM accounts WHERE source = ? AND account_id = ? LIMIT 1",
                        (source, account_id),
                    ).fetchone()
                    is not None
                ):
                    self._conn.rollback()
                    return False
                now_dt = datetime.now(dt_timezone.utc)
                now = now_dt.isoformat()
                stale_before = (
                    now_dt - timedelta(seconds=max(0.0, float(stale_seconds)))
                ).isoformat()
                row = self._conn.execute(
                    """
                    SELECT source, account_id, status, claim_token, attempts, max_attempts, updated_at
                    FROM media_download_jobs
                    WHERE job_id = ?
                    """,
                    (job_id,),
                ).fetchone()
                if row is None:
                    self._conn.rollback()
                    return True
                if source is not None and str(row["source"]) != source:
                    self._conn.rollback()
                    return False
                if account_id is not None and str(row["account_id"]) != account_id:
                    self._conn.rollback()
                    return False
                if (
                    expected_generation is not None
                    and not self._account_generation_matches_unlocked(
                        str(row["source"]),
                        str(row["account_id"]),
                        expected_generation,
                    )
                ):
                    self._conn.rollback()
                    return False
                status = str(row["status"])
                current_token = int(row["claim_token"])
                if status != "downloading" or current_token > int(expected_claim_token):
                    self._conn.rollback()
                    return True
                if (
                    not allow_fencing_downloading
                    or current_token < int(expected_claim_token)
                    or str(row["updated_at"]) > stale_before
                ):
                    self._conn.rollback()
                    return False
                attempts = int(row["attempts"])
                max_attempts = int(row["max_attempts"])
                if attempts >= max_attempts:
                    cur = self._conn.execute(
                        """
                        UPDATE media_download_jobs
                        SET status = 'failed',
                            claim_token = claim_token + 1,
                            error_code = COALESCE(error_code, 'media_download_stale_exhausted'),
                            last_error = COALESCE(last_error, 'stale download lease exhausted max attempts'),
                            next_attempt_at = NULL,
                            updated_at = ?,
                            completed_at = ?
                        WHERE job_id = ? AND status = 'downloading' AND claim_token = ? AND updated_at <= ?
                        """,
                        (now, now, job_id, int(expected_claim_token), stale_before),
                    )
                else:
                    cur = self._conn.execute(
                        """
                        UPDATE media_download_jobs
                        SET status = 'retry',
                            claim_token = claim_token + 1,
                            next_attempt_at = ?,
                            error_code = COALESCE(error_code, 'media_download_stale'),
                            last_error = COALESCE(last_error, 'stale download lease fenced during cleanup'),
                            updated_at = ?
                        WHERE job_id = ? AND status = 'downloading' AND claim_token = ? AND updated_at <= ?
                        """,
                        (now, now, job_id, int(expected_claim_token), stale_before),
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

    def list_media_jobs_with_pending_paths(
        self,
        *,
        account_id: str | None = None,
        source: str = SOURCE_TELEGRAM,
        stale_seconds: float = 300.0,
        include_deleted_accounts: bool = True,
        deleted_accounts_only: bool = False,
    ) -> list[dict[str, Any]]:
        stale_before = (
            datetime.now(dt_timezone.utc) - timedelta(seconds=max(0.0, float(stale_seconds)))
        ).isoformat()
        with self._lock:
            if deleted_accounts_only:
                rows = self._conn.execute(
                    """
                    SELECT job_id, account_id, claim_token, status, updated_at, pending_file_path, error_code
                    FROM media_download_jobs
                    WHERE source = ?
                      AND pending_file_path IS NOT NULL
                      AND status = 'canceled'
                      AND error_code = 'account_deleted'
                      AND NOT EXISTS (
                        SELECT 1 FROM accounts a
                        WHERE a.source = media_download_jobs.source
                          AND a.account_id = media_download_jobs.account_id
                      )
                    """,
                    (source,),
                ).fetchall()
            elif account_id is None:
                rows = self._conn.execute(
                    """
                    SELECT job_id, account_id, claim_token, status, updated_at, pending_file_path, error_code
                    FROM media_download_jobs
                    WHERE source = ?
                      AND pending_file_path IS NOT NULL
                      AND (status != 'downloading' OR updated_at <= ?)
                    """,
                    (source, stale_before),
                ).fetchall()
            elif include_deleted_accounts:
                rows = self._conn.execute(
                    """
                    SELECT job_id, account_id, claim_token, status, updated_at, pending_file_path, error_code
                    FROM media_download_jobs
                    WHERE source = ?
                      AND pending_file_path IS NOT NULL
                      AND (
                        (account_id = ? AND (status != 'downloading' OR updated_at <= ?))
                        OR (
                          status = 'canceled'
                          AND error_code = 'account_deleted'
                          AND NOT EXISTS (
                            SELECT 1 FROM accounts a
                            WHERE a.source = media_download_jobs.source
                              AND a.account_id = media_download_jobs.account_id
                          )
                        )
                      )
                    """,
                    (source, account_id, stale_before),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT job_id, account_id, claim_token, status, updated_at, pending_file_path, error_code
                    FROM media_download_jobs
                    WHERE source = ? AND account_id = ?
                      AND pending_file_path IS NOT NULL
                      AND (status != 'downloading' OR updated_at <= ?)
                    """,
                    (source, account_id, stale_before),
                ).fetchall()
        return [_row_to_dict(row) for row in rows]

    def cleanup_orphan_media_pending_paths(
        self,
        *,
        account_id: str | None = None,
        source: str = SOURCE_TELEGRAM,
        stale_seconds: float = 300.0,
        include_deleted_accounts: bool = True,
        deleted_accounts_only: bool = False,
        stop_event: threading.Event | None = None,
        expected_generation: int | None = None,
        is_external_protected: Callable[[str], bool] | None = None,
    ) -> bool:
        """Clean up DB-tracked pending/superseded media paths; returns True when retryable items remain."""
        if stop_event is not None and stop_event.is_set():
            return False
        if (
            account_id is not None
            and expected_generation is not None
            and not self.account_generation_matches(source, account_id, expected_generation=expected_generation)
        ):
            return False
        has_remaining = False
        for pending in self.list_media_jobs_with_pending_paths(
            account_id=account_id,
            source=source,
            stale_seconds=stale_seconds,
            include_deleted_accounts=include_deleted_accounts,
            deleted_accounts_only=deleted_accounts_only,
        ):
            if stop_event is not None and stop_event.is_set():
                return True
            if (
                account_id is not None
                and expected_generation is not None
                and not self.account_generation_matches(source, account_id, expected_generation=expected_generation)
            ):
                return False
            item_expected_generation = (
                expected_generation
                if account_id is not None and str(pending["account_id"]) == account_id
                else None
            )
            cleared, _unlinked = self.cleanup_media_download_pending_path(
                str(pending["job_id"]),
                expected_claim_token=int(pending["claim_token"]),
                require_downloading=False,
                stale_seconds=stale_seconds,
                expected_generation=item_expected_generation,
                is_external_protected=is_external_protected,
            )
            if not cleared:
                has_remaining = True
        return has_remaining

    def cleanup_orphan_media_staging_dirs(
        self,
        *,
        account_id: str | None = None,
        source: str = SOURCE_TELEGRAM,
        stale_seconds: float = 300.0,
        include_deleted_accounts: bool = True,
        deleted_accounts_only: bool = False,
        active_account_ids: Iterable[str] | None = None,
        allow_fencing_downloading: bool = True,
        only_job_ids: set[str] | None = None,
        stop_event: threading.Event | None = None,
        expected_generation: int | None = None,
    ) -> bool:
        """Remove fenced/stale `.part-<job_id>-t<token>` staging directories; returns True when retryable items remain."""
        if stop_event is not None and stop_event.is_set():
            return False
        if (
            account_id is not None
            and expected_generation is not None
            and not self.account_generation_matches(source, account_id, expected_generation=expected_generation)
        ):
            return False
        has_remaining = False
        media_root = self.database_path.parent / "media"
        if not media_root.exists():
            return False
        active_accounts: set[str] = set(active_account_ids or ())
        with self._lock:
            rows = self._conn.execute(
                "SELECT account_id FROM accounts WHERE source = ?",
                (source,),
            ).fetchall()
            active_accounts.update(str(row["account_id"]) for row in rows)

        account_dirs: list[Path] = []
        seen_names: set[str] = set()
        if not deleted_accounts_only and account_id is not None:
            own_dir = media_root / account_id
            if own_dir.is_dir():
                account_dirs.append(own_dir)
                seen_names.add(account_id)
        if deleted_accounts_only or account_id is None or include_deleted_accounts:
            try:
                children = list(media_root.iterdir())
            except OSError:
                return True
            for child in children:
                if stop_event is not None and stop_event.is_set():
                    return True
                if not child.is_dir() or child.name in seen_names:
                    continue
                if deleted_accounts_only or (account_id is not None and include_deleted_accounts):
                    if child.name in active_accounts:
                        continue
                account_dirs.append(child)
                seen_names.add(child.name)

        for acc_dir in account_dirs:
            if stop_event is not None and stop_event.is_set():
                return True
            if (
                account_id is not None
                and expected_generation is not None
                and not self.account_generation_matches(source, account_id, expected_generation=expected_generation)
            ):
                return False
            is_deleted_account_dir = deleted_accounts_only or (
                account_id is not None and acc_dir.name != account_id
            )
            dir_expected_generation = (
                expected_generation
                if account_id is not None and acc_dir.name == account_id
                else None
            )
            dir_allow_fencing_downloading = False if is_deleted_account_dir else allow_fencing_downloading
            try:
                chat_dirs = list(acc_dir.iterdir())
            except FileNotFoundError:
                continue
            except OSError:
                has_remaining = True
                continue
            for chat_dir in chat_dirs:
                if stop_event is not None and stop_event.is_set():
                    return True
                if not chat_dir.is_dir():
                    continue
                try:
                    entries = list(chat_dir.iterdir())
                except FileNotFoundError:
                    continue
                except OSError:
                    has_remaining = True
                    continue
                for entry in entries:
                    if stop_event is not None and stop_event.is_set():
                        return True
                    if (
                        account_id is not None
                        and expected_generation is not None
                        and not self.account_generation_matches(
                            source,
                            account_id,
                            expected_generation=expected_generation,
                        )
                    ):
                        return False
                    if not entry.name.startswith(".part-") or not entry.is_dir():
                        continue
                    parsed = _parse_media_staging_dir_name(entry.name)
                    if parsed is None:
                        continue
                    job_id, token = parsed
                    if only_job_ids is not None and job_id not in only_job_ids:
                        continue
                    if not self.fence_stale_media_download_claim(
                        job_id,
                        expected_claim_token=token,
                        stale_seconds=stale_seconds,
                        source=source,
                        account_id=acc_dir.name,
                        allow_fencing_downloading=dir_allow_fencing_downloading,
                        expected_generation=dir_expected_generation,
                        require_account_deleted=is_deleted_account_dir,
                    ):
                        continue
                    if (
                        account_id is not None
                        and expected_generation is not None
                        and not self.account_generation_matches(
                            source,
                            account_id,
                            expected_generation=expected_generation,
                        )
                    ):
                        return False
                    if is_deleted_account_dir:
                        with self._lock:
                            recreated = self._conn.execute(
                                "SELECT 1 FROM accounts WHERE source = ? AND account_id = ? LIMIT 1",
                                (source, acc_dir.name),
                            ).fetchone()
                        if recreated is not None:
                            continue
                    try:
                        shutil.rmtree(entry)
                    except FileNotFoundError:
                        pass
                    except OSError:
                        has_remaining = True
        return has_remaining

    def cleanup_deleted_account_media_artifacts(
        self,
        *,
        source: str = SOURCE_TELEGRAM,
        stale_seconds: float = 300.0,
        active_account_ids: Iterable[str] | None = None,
        stop_event: threading.Event | None = None,
    ) -> bool:
        """Clean up both staging dirs and pending paths left behind by deleted accounts."""
        if stop_event is not None and stop_event.is_set():
            return False
        has_remaining_fs = self.cleanup_orphan_media_staging_dirs(
            source=source,
            stale_seconds=stale_seconds,
            deleted_accounts_only=True,
            active_account_ids=active_account_ids,
            stop_event=stop_event,
        )
        if stop_event is not None and stop_event.is_set():
            return has_remaining_fs
        has_remaining_pending = self.cleanup_orphan_media_pending_paths(
            source=source,
            stale_seconds=stale_seconds,
            deleted_accounts_only=True,
            stop_event=stop_event,
        )
        return has_remaining_fs or has_remaining_pending

    def _filter_unreferenced_pending_paths_unlocked(self, pending_path: str | None) -> str | None:
        """Filter pending_path(s) down to those not currently referenced in media_files without unlinking pre-commit."""
        if not pending_path:
            return None
        unreferenced = [
            candidate
            for candidate in _parse_pending_paths(pending_path)
            if not self._media_file_path_referenced_unlocked(candidate)
        ]
        return _encode_pending_paths(unreferenced)


def _parse_media_staging_dir_name(name: str) -> tuple[str, int] | None:
    if not name.startswith(".part-"):
        return None
    body = name[len(".part-") :]
    job_id, sep, token_str = body.rpartition("-t")
    if not sep or not job_id or not token_str.isdigit():
        return None
    return job_id, int(token_str)


def _unlink_file_confirmed(file_path: str) -> bool:
    """Remove file_path (and its empty job-claim publish directory, if any).

    Returns True only when unlink succeeds or raises FileNotFoundError; any other
    OSError (such as EACCES/EBUSY) returns False so callers keep the path for retry.
    """
    path = Path(file_path)
    try:
        path.unlink()
    except FileNotFoundError:
        pass
    except OSError:
        return False
    parent = path.parent
    parent_name = parent.name
    if parent_name.startswith("mdj_") and "-t" in parent_name:
        try:
            parent.rmdir()
        except OSError:
            pass
    return True


def _parse_pending_paths(raw: str | None) -> list[str]:
    if not raw:
        return []
    text = str(raw)
    if text.startswith("["):
        try:
            parsed = json.loads(text)
            if isinstance(parsed, list):
                return [str(item) for item in parsed if item]
        except json.JSONDecodeError:
            pass
    return [text]


def _encode_pending_paths(paths: list[str]) -> str | None:
    unique = [str(p) for p in dict.fromkeys(paths) if p]
    if not unique:
        return None
    if len(unique) == 1:
        return unique[0]
    return json.dumps(unique, ensure_ascii=False)


def collect_package_json_media_refs(pkg_json: Path) -> tuple[set[str], str | None]:
    """Parse a retained daily `package.json` and return `(resolved_media_paths, error_or_none)`."""
    try:
        payload = json.loads(pkg_json.read_text(encoding="utf-8"))
    except Exception as exc:
        return set(), str(exc)
    if not isinstance(payload, dict):
        return set(), "root payload is not a JSON object"
    refs: set[str] = set()
    for section in ("important_origins", "point_origins"):
        section_items = payload.get(section)
        if section_items is None:
            continue
        if not isinstance(section_items, list):
            return set(), f"{section} is not a list"
        for origin_item in section_items:
            if not isinstance(origin_item, dict):
                continue
            for msg in origin_item.get("messages") or []:
                if not isinstance(msg, dict):
                    continue
                for media in msg.get("media_files") or []:
                    if isinstance(media, dict) and media.get("file_path"):
                        refs.add(str(Path(str(media["file_path"])).expanduser().resolve()))
    normal_groups = payload.get("normal_groups")
    if normal_groups is not None:
        if not isinstance(normal_groups, list):
            return set(), "normal_groups is not a list"
        for grp in normal_groups:
            if not isinstance(grp, dict):
                continue
            for origin_item in grp.get("origins") or []:
                if not isinstance(origin_item, dict):
                    continue
                for msg in origin_item.get("messages") or []:
                    if not isinstance(msg, dict):
                        continue
                    for media in msg.get("media_files") or []:
                        if isinstance(media, dict) and media.get("file_path"):
                            refs.add(str(Path(str(media["file_path"])).expanduser().resolve()))
    return refs, None
