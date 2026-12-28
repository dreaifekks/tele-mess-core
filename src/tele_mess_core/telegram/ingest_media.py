from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone as dt_timezone
import functools
import inspect
import json
import logging
import os
import shutil
import threading
from pathlib import Path
from typing import Any, Callable

from tele_mess_core.models import MediaFileRecord, SOURCE_TELEGRAM, utc_now_iso
from tele_mess_core.telegram.runtime import classify_telegram_exception


def _coerce_messages(*args: Any, **kwargs: Any) -> Any:
    from tele_mess_core.telegram.ingest_backfill import _coerce_messages as _impl
    return _impl(*args, **kwargs)


def _seconds_until_iso(*args: Any, **kwargs: Any) -> Any:
    from tele_mess_core.telegram.ingest_backfill import _seconds_until_iso as _impl
    return _impl(*args, **kwargs)


def _message_media_is_sticker_like(*args: Any, **kwargs: Any) -> Any:
    from tele_mess_core.telegram.ingest import _message_media_is_sticker_like as _impl
    return _impl(*args, **kwargs)


class _MediaDownloadResultError(RuntimeError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


class _MediaTooLargeAbort(RuntimeError):
    pass


class _TelegramIngestMediaMixin:
    def _start_media_worker(self) -> None:
        if self._closed:
            return
        self._media_cleanup_stop.clear()
        if self._media_worker_task is not None and not self._media_worker_task.done():
            self._media_wakeup.set()
            return
        self._media_worker_task = asyncio.create_task(
            self._media_worker_loop(),
            name=f"telegram-media-worker-{self.account_id}",
        )
        self._media_wakeup.set()

    async def _media_worker_loop(self) -> None:
        retry_cap = 8
        pending_retry_count = 0
        fs_retry_count = 0
        stale_seconds = max(0.0, float(self.media_download.stale_seconds))
        fs_clean_interval = max(30.0, min(stale_seconds, 300.0))
        pending_clean_interval = min(max(1.0, stale_seconds / 2.0), 30.0)
        loop = asyncio.get_running_loop()
        next_pending_cleanup_at: float | None = None
        next_fs_cleanup_at: float = loop.time()

        async def _run_fs_cleanup() -> None:
            nonlocal fs_retry_count, next_fs_cleanup_at
            if self._closed or self._media_cleanup_stop.is_set():
                return
            has_remaining_fs = False
            thread_done = threading.Event()
            async_done = asyncio.Event()
            inflight = (thread_done, async_done)
            self._media_cleanup_inflight = inflight
            cleanup_fn = functools.partial(self._cleanup_staging_dirs, stop_event=self._media_cleanup_stop)
            future = loop.run_in_executor(
                None,
                _run_cleanup_in_thread,
                loop,
                cleanup_fn,
                thread_done,
                async_done,
            )
            try:
                has_remaining_fs = await asyncio.shield(future)
            except asyncio.CancelledError:
                self._media_cleanup_stop.set()
                if not thread_done.is_set():
                    await async_done.wait()
                raise
            except Exception as exc:
                has_remaining_fs = True
                self.logger.warning(
                    "Failed to clean up orphan media staging dirs for account=%s: %s",
                    self.account_id,
                    exc,
                )
            finally:
                if thread_done.is_set() and self._media_cleanup_inflight is inflight:
                    self._media_cleanup_inflight = None
            if not has_remaining_fs:
                fs_retry_count = 0
                next_fs_cleanup_at = loop.time() + fs_clean_interval
            else:
                base_delay = max(0.05, float(self.media_download.retry_delay_seconds or 0.05))
                delay = min(base_delay * (2 ** min(fs_retry_count, retry_cap)), 60.0)
                fs_retry_count = min(fs_retry_count + 1, retry_cap)
                next_fs_cleanup_at = loop.time() + delay

        def _run_pending_cleanup() -> None:
            nonlocal pending_retry_count, next_pending_cleanup_at
            has_remaining_pending = False
            try:
                has_remaining_pending = self._cleanup_pending_media_paths(stop_event=self._media_cleanup_stop)
            except Exception as exc:
                has_remaining_pending = True
                self.logger.warning(
                    "Failed to clean up pending media paths for account=%s: %s",
                    self.account_id,
                    exc,
                )
            if not has_remaining_pending:
                pending_retry_count = 0
                next_pending_cleanup_at = loop.time() + pending_clean_interval
            else:
                base_delay = max(0.05, float(self.media_download.retry_delay_seconds or 0.05))
                delay = min(base_delay * (2 ** min(pending_retry_count, retry_cap)), 60.0)
                pending_retry_count = min(pending_retry_count + 1, retry_cap)
                next_pending_cleanup_at = loop.time() + delay

        try:
            if self._deactivate_if_stale():
                return
            await _run_fs_cleanup()
            if self._deactivate_if_stale():
                return
            _run_pending_cleanup()
            while not self._closed:
                if self._deactivate_if_stale():
                    break
                self._media_wakeup.clear()
                if self.client is None:
                    await self._wait_media_wakeup(1.0)
                    continue
                is_connected = getattr(self.client, "is_connected", None)
                if callable(is_connected) and not is_connected():
                    await self._wait_media_wakeup(1.0)
                    continue
                try:
                    job = self.store.claim_media_download_job(
                        self.account_id,
                        source=SOURCE_TELEGRAM,
                        stale_seconds=self.media_download.stale_seconds,
                        expected_generation=self._account_generation,
                    )
                except Exception as exc:
                    self.logger.warning(
                        "Failed to claim media download job for account=%s: %s",
                        self.account_id,
                        exc,
                    )
                    await self._wait_media_wakeup(1.0)
                    continue
                if job is not None:
                    pending_retry_count = 0
                    next_pending_cleanup_at = None
                    try:
                        await self._execute_media_download_job(job)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        self.logger.warning(
                            "Media download job %s failed during state persistence for account=%s: %s",
                            job.get("job_id"),
                            self.account_id,
                            exc,
                        )
                        await self._wait_media_wakeup(1.0)
                    continue
                if self._deactivate_if_stale():
                    break
                now_mono = loop.time()
                if next_pending_cleanup_at is None or now_mono >= next_pending_cleanup_at:
                    _run_pending_cleanup()
                if now_mono >= next_fs_cleanup_at:
                    await _run_fs_cleanup()
                if self._deactivate_if_stale():
                    break
                try:
                    next_due = self.store.next_media_download_due_at(
                        self.account_id,
                        source=SOURCE_TELEGRAM,
                        stale_seconds=self.media_download.stale_seconds,
                    )
                except Exception as exc:
                    self.logger.warning(
                        "Failed to inspect media download queue for account=%s: %s",
                        self.account_id,
                        exc,
                    )
                    await self._wait_media_wakeup(1.0)
                    continue
                idle_poll_seconds = min(
                    max(0.05, float(self.media_download.retry_delay_seconds or 0.25)),
                    1.0,
                )
                if next_due is None:
                    sleep_seconds = idle_poll_seconds
                else:
                    sleep_seconds = min(_seconds_until_iso(next_due), idle_poll_seconds)
                now_after = loop.time()
                if next_pending_cleanup_at is not None:
                    sleep_seconds = min(sleep_seconds, max(0.0, next_pending_cleanup_at - now_after))
                sleep_seconds = min(sleep_seconds, max(0.0, next_fs_cleanup_at - now_after))
                if sleep_seconds > 0:
                    await self._wait_media_wakeup(sleep_seconds)
                if self._media_wakeup.is_set():
                    pending_retry_count = 0
                    next_pending_cleanup_at = None
        except asyncio.CancelledError:
            raise
        finally:
            if self._media_worker_task is asyncio.current_task():
                self._media_worker_task = None

    def _cleanup_staging_dirs(self, *, stop_event: threading.Event | None = None) -> bool:
        stale_seconds = max(0.0, float(self.media_download.stale_seconds))
        return self.store.cleanup_orphan_media_staging_dirs(
            account_id=self.account_id,
            source=SOURCE_TELEGRAM,
            stale_seconds=stale_seconds,
            include_deleted_accounts=True,
            stop_event=stop_event,
            expected_generation=self._account_generation,
        )

    def _cleanup_pending_media_paths(self, *, stop_event: threading.Event | None = None) -> bool:
        stale_seconds = max(0.0, float(self.media_download.stale_seconds))
        return self.store.cleanup_orphan_media_pending_paths(
            account_id=self.account_id,
            source=SOURCE_TELEGRAM,
            stale_seconds=stale_seconds,
            include_deleted_accounts=True,
            stop_event=stop_event,
            expected_generation=self._account_generation,
        )

    def _cleanup_orphan_media_artifacts(self) -> bool:
        """Remove stale job staging directories and uncommitted pending publish files after crashes.

        Returns True when any orphan artifact could not be removed and should be retried later.
        """
        has_remaining_fs = self._cleanup_staging_dirs()
        has_remaining_pending = self._cleanup_pending_media_paths()
        return has_remaining_fs or has_remaining_pending

    def _cleanup_prior_job_staging_dirs(self, target_dir: Path, job_id: str, current_token: int) -> None:
        if not target_dir.exists():
            return
        prefix = f".part-{job_id}-t"
        for entry in target_dir.iterdir():
            if not entry.is_dir() or not entry.name.startswith(prefix):
                continue
            parsed = _parse_staging_dir_name(entry.name)
            if parsed is not None and parsed[0] == job_id and parsed[1] < current_token:
                shutil.rmtree(entry, ignore_errors=True)

    async def _wait_media_wakeup(self, timeout: float) -> None:
        if timeout <= 0:
            return
        try:
            await asyncio.wait_for(self._media_wakeup.wait(), timeout=timeout)
        except TimeoutError:
            return

    async def process_pending_media_downloads(self, *, max_jobs: int | None = None) -> int:
        """Deterministically drain currently due media download jobs for this account."""
        if self._stop_if_generation_stale():
            return 0
        self._cleanup_orphan_media_artifacts()
        processed = 0
        while max_jobs is None or processed < max_jobs:
            if self._stop_if_generation_stale():
                break
            job = self.store.claim_media_download_job(
                self.account_id,
                source=SOURCE_TELEGRAM,
                stale_seconds=self.media_download.stale_seconds,
                expected_generation=self._account_generation,
            )
            if job is None:
                if not self._stop_if_generation_stale():
                    self._cleanup_orphan_media_artifacts()
                break
            await self._execute_media_download_job(job)
            processed += 1
        return processed

    async def _execute_media_download_job(self, job: dict[str, Any]) -> None:
        from telethon.tl.types import MessageService

        job_id = str(job["job_id"])
        claim_token = int(job["claim_token"])
        attempts = int(job["attempts"])
        max_attempts = int(job["max_attempts"])
        chat_id = int(job["chat_id"])
        message_id = int(job["message_id"])
        topic_id = int(job.get("topic_id") or 0)
        is_sticker_like = bool(job.get("is_sticker_like", False))
        replace_existing = bool(job.get("replace_existing", False))
        effective_is_sticker = is_sticker_like
        media_kind = job.get("media_kind")
        target_dir = self.store.database_path.parent / "media" / self.account_id / str(chat_id)
        attempt_dir: Path | None = None
        heartbeat_task: asyncio.Task[None] | None = None

        async def _heartbeat_loop() -> None:
            interval = max(0.05, min(float(self.media_download.stale_seconds) / 3.0, 30.0))
            retry_interval = max(0.02, min(interval / 2.0, 0.25))
            sleep_for = interval
            while True:
                await asyncio.sleep(sleep_for)
                try:
                    alive = self.store.heartbeat_media_download_job(
                        job_id,
                        expected_claim_token=claim_token,
                        expected_generation=self._account_generation,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.logger.debug(
                        "Transient lease heartbeat error for media job %s (claim_token=%s): %s",
                        job_id,
                        claim_token,
                        exc,
                    )
                    sleep_for = retry_interval
                    continue
                if not alive:
                    return
                sleep_for = interval

        try:
            if self._stop_if_generation_stale():
                return
            # Start lease heartbeat immediately upon claim so slow get_messages() RPCs never expire the lease.
            heartbeat_task = asyncio.create_task(
                _heartbeat_loop(),
                name=f"media-download-heartbeat-{job_id}",
            )
            self._cleanup_prior_job_staging_dirs(target_dir, job_id, claim_token)
            if job.get("pending_file_path"):
                cleared, _unlinked = self.store.cleanup_media_download_pending_path(
                    job_id,
                    expected_claim_token=claim_token,
                    require_downloading=True,
                    expected_generation=self._account_generation,
                )
                if self._stop_if_generation_stale():
                    return
                if not cleared:
                    raise _MediaDownloadResultError(
                        "media_cleanup_failed",
                        "previous uncommitted media file could not be cleaned up",
                    )
            self._media_cleanup_failures.pop(job_id, None)

            if not replace_existing:
                existing_media = self.store.list_media_files(
                    account_id=self.account_id,
                    chat_id=chat_id,
                    message_id=message_id,
                )
                if existing_media:
                    self.store.complete_media_download_job(
                        job_id,
                        expected_claim_token=claim_token,
                        expected_generation=self._account_generation,
                    )
                    return

            stored_message = self.store.get_message(SOURCE_TELEGRAM, self.account_id, chat_id, message_id)
            if stored_message is None or stored_message.get("deleted_at") is not None:
                self.store.cancel_media_download_job(
                    job_id,
                    reason="message_deleted",
                    expected_claim_token=claim_token,
                    expected_generation=self._account_generation,
                )
                return
            topic_id = int(stored_message.get("topic_id") or topic_id or 0)

            if not self._should_download_media_for(
                chat_id,
                topic_id,
                is_sticker_like=is_sticker_like,
            ):
                self.store.cancel_media_download_job(
                    job_id,
                    reason="policy_disabled",
                    expected_claim_token=claim_token,
                    expected_generation=self._account_generation,
                )
                return

            if self.client is None:
                self.store.release_media_download_job(
                    job_id,
                    error="client_unavailable",
                    expected_claim_token=claim_token,
                    expected_generation=self._account_generation,
                )
                return

            fetched = await self.client.get_messages(chat_id, ids=message_id)
            if self._stop_if_generation_stale():
                return
            refreshed_messages = _coerce_messages(fetched)
            refreshed_msg = next(
                (
                    item
                    for item in refreshed_messages
                    if int(getattr(item, "id", 0)) == message_id
                    and (
                        getattr(item, "chat_id", None) is None
                        or int(getattr(item, "chat_id")) == chat_id
                    )
                ),
                None,
            )
            if refreshed_msg is None:
                self.store.cancel_media_download_job(
                    job_id,
                    reason="message_not_found",
                    expected_claim_token=claim_token,
                    expected_generation=self._account_generation,
                    supersede_existing_media=False,
                )
                return
            if isinstance(refreshed_msg, MessageService):
                self.store.cancel_media_download_job(
                    job_id,
                    reason="media_unavailable",
                    expected_claim_token=claim_token,
                    expected_generation=self._account_generation,
                    supersede_existing_media=replace_existing,
                )
                return

            refreshed_is_sticker = _message_media_is_sticker_like(refreshed_msg)
            effective_is_sticker = refreshed_is_sticker
            if not self._should_download_media_for(
                chat_id,
                topic_id,
                is_sticker_like=refreshed_is_sticker,
            ):
                self.store.cancel_media_download_job(
                    job_id,
                    reason="policy_disabled",
                    expected_claim_token=claim_token,
                    expected_generation=self._account_generation,
                )
                return

            if not _message_media_downloadable(refreshed_msg, include_stickers=refreshed_is_sticker):
                self.store.cancel_media_download_job(
                    job_id,
                    reason="media_unavailable",
                    expected_claim_token=claim_token,
                    expected_generation=self._account_generation,
                    supersede_existing_media=replace_existing,
                )
                return

            max_bytes = self.media_download.max_file_size_bytes()
            refreshed_size = _message_media_size_bytes(refreshed_msg)
            if max_bytes is not None and refreshed_size is not None and refreshed_size > max_bytes:
                self.store.cancel_media_download_job(
                    job_id,
                    reason="media_too_large",
                    expected_claim_token=claim_token,
                    expected_generation=self._account_generation,
                    supersede_existing_media=replace_existing,
                )
                return

            if self._stop_if_generation_stale():
                return
            refreshed_media_kind = (
                type(refreshed_msg.media).__name__
                if getattr(refreshed_msg, "media", None) is not None
                else media_kind
            )
            target_dir.mkdir(parents=True, exist_ok=True)
            attempt_dir = target_dir / f".part-{job_id}-t{claim_token}"
            if attempt_dir.exists():
                shutil.rmtree(attempt_dir, ignore_errors=True)
            attempt_dir.mkdir(parents=True, exist_ok=True)

            try:
                if max_bytes is not None and _accepts_progress_callback(refreshed_msg.download_media):
                    def _progress_guard(current: int, total: int | None = None) -> None:
                        if (total is not None and int(total) > max_bytes) or int(current) > max_bytes:
                            raise _MediaTooLargeAbort(f"media exceeds max_file_size_mb ({max_bytes} bytes)")

                    downloaded = await refreshed_msg.download_media(
                        file=str(attempt_dir),
                        progress_callback=_progress_guard,
                    )
                else:
                    downloaded = await refreshed_msg.download_media(file=str(attempt_dir))
            except _MediaTooLargeAbort:
                shutil.rmtree(attempt_dir, ignore_errors=True)
                attempt_dir = None
                if self._stop_if_generation_stale():
                    return
                self.store.cancel_media_download_job(
                    job_id,
                    reason="media_too_large",
                    expected_claim_token=claim_token,
                    expected_generation=self._account_generation,
                    supersede_existing_media=replace_existing,
                )
                return

            if self._stop_if_generation_stale():
                return
            if not downloaded:
                raise _MediaDownloadResultError(
                    "media_download_empty",
                    "download_media returned no file path",
                )
            staged_path = Path(downloaded)
            if not staged_path.exists():
                raise _MediaDownloadResultError(
                    "media_download_missing",
                    "download_media file path does not exist",
                )
            current_max_bytes = self.media_download.max_file_size_bytes()
            if current_max_bytes is not None and staged_path.stat().st_size > current_max_bytes:
                shutil.rmtree(attempt_dir, ignore_errors=True)
                attempt_dir = None
                self.store.cancel_media_download_job(
                    job_id,
                    reason="media_too_large",
                    expected_claim_token=claim_token,
                    expected_generation=self._account_generation,
                    supersede_existing_media=replace_existing,
                )
                return

            planned_final_path: Path | None = None
            for suffix_index in range(8):
                candidate_path = _exclusive_media_target_path(
                    target_dir,
                    staged_path.name,
                    job_id=job_id,
                    claim_token=claim_token,
                    suffix_index=suffix_index,
                )
                if candidate_path.exists():
                    continue
                reserve_status = self.store.record_media_download_pending_path(
                    job_id,
                    expected_claim_token=claim_token,
                    pending_file_path=str(candidate_path),
                    expected_generation=self._account_generation,
                )
                if reserve_status == "ok":
                    planned_final_path = candidate_path
                    break
                if reserve_status == "stale_claim":
                    self._stop_if_generation_stale()
                    return
                if reserve_status == "pending_uncleaned":
                    raise _MediaDownloadResultError(
                        "media_cleanup_failed",
                        "previous uncommitted media file could not be cleaned up",
                    )
            if planned_final_path is None:
                raise _MediaDownloadResultError(
                    "media_path_conflict",
                    "failed to reserve an exclusive media publish path",
                )

            def _prepare_media() -> MediaFileRecord:
                file_size = staged_path.stat().st_size
                media_record = MediaFileRecord(
                    source=SOURCE_TELEGRAM,
                    account_id=self.account_id,
                    chat_id=chat_id,
                    message_id=message_id,
                    file_path=str(planned_final_path),
                    media_kind=refreshed_media_kind,
                    file_size=file_size,
                    downloaded_at=utc_now_iso(),
                    raw_json=json.dumps({"downloaded": str(planned_final_path)}, ensure_ascii=False),
                )
                planned_final_path.parent.mkdir(parents=True, exist_ok=True)
                import tele_mess_core.telegram.ingest as _ingest_mod
                _ingest_mod.os.replace(staged_path, planned_final_path)
                return media_record

            def _rollback_media(media_record: MediaFileRecord) -> None:
                path = Path(media_record.file_path)
                path.unlink(missing_ok=True)
                try:
                    path.parent.rmdir()
                except OSError:
                    pass

            outcome, _published = self.store.complete_media_download_with_file(
                job_id=job_id,
                expected_claim_token=claim_token,
                source=SOURCE_TELEGRAM,
                account_id=self.account_id,
                chat_id=chat_id,
                topic_id=topic_id,
                is_sticker_like=refreshed_is_sticker,
                prepare_media=_prepare_media,
                rollback_media=_rollback_media,
                expected_generation=self._account_generation,
            )
            if outcome == "stale_claim":
                self._stop_if_generation_stale()
                return
            if outcome == "completed" and attempts > 1:
                self._record_operation(
                    "media_download",
                    "ok",
                    subject_type="message",
                    subject_id=f"{chat_id}/{message_id}",
                    error={"attempts": attempts, "job_id": job_id},
                )
        except asyncio.CancelledError:
            if attempt_dir is not None:
                shutil.rmtree(attempt_dir, ignore_errors=True)
                attempt_dir = None
            try:
                self.store.release_media_download_job(
                    job_id,
                    error="worker_stopped",
                    expected_claim_token=claim_token,
                    expected_generation=self._account_generation,
                )
            except Exception as exc:
                self.logger.debug("Failed to release media download job %s on cancel: %s", job_id, exc)
            raise
        except Exception as exc:
            if attempt_dir is not None:
                shutil.rmtree(attempt_dir, ignore_errors=True)
                attempt_dir = None
            if self._stop_if_generation_stale():
                return
            if not self._should_download_media_for(
                chat_id,
                topic_id,
                is_sticker_like=effective_is_sticker,
            ):
                self.store.cancel_media_download_job(
                    job_id,
                    reason="policy_disabled",
                    expected_claim_token=claim_token,
                    expected_generation=self._account_generation,
                )
                return
            if isinstance(exc, _MediaDownloadResultError):
                error = classify_telegram_exception(exc, default_code=exc.code)
            else:
                error = classify_telegram_exception(exc, default_code="media_download_failed")
            self.logger.warning(
                "Failed to download media for account=%s chat=%s message=%s attempt=%s/%s: %s",
                self.account_id,
                chat_id,
                message_id,
                attempts,
                max_attempts,
                error.message,
            )
            if error.code == "flood_wait":
                wait_seconds = max(1.0, float(error.retry_after or 30))
                next_at = (datetime.now(dt_timezone.utc) + timedelta(seconds=wait_seconds)).isoformat()
                self.store.retry_media_download_job(
                    job_id,
                    error=error.message,
                    error_code=error.code,
                    next_attempt_at=next_at,
                    expected_claim_token=claim_token,
                    preserve_attempt_budget=True,
                    expected_generation=self._account_generation,
                )
                return
            if error.code == "media_cleanup_failed":
                if job_id in self._media_cleanup_failures:
                    cleanup_step = self._media_cleanup_failures[job_id]
                elif job.get("error_code") == "media_cleanup_failed":
                    cleanup_step = min(max(1, claim_token - attempts), 10)
                else:
                    cleanup_step = 0
                self._media_cleanup_failures[job_id] = min(cleanup_step + 1, 16)
                configured_base = float(self.media_download.retry_delay_seconds)
                base_delay = max(0.01, configured_base) if configured_base > 0 else 0.05
                configured_max = float(self.media_download.max_retry_delay_seconds)
                max_delay = max(base_delay, configured_max if configured_max > 0 else 60.0)
                backoff = min(base_delay * (2 ** min(cleanup_step, 16)), max_delay)
                next_at = (datetime.now(dt_timezone.utc) + timedelta(seconds=backoff)).isoformat()
                self.store.retry_media_download_job(
                    job_id,
                    error=error.message,
                    error_code=error.code,
                    next_attempt_at=next_at,
                    expected_claim_token=claim_token,
                    preserve_attempt_budget=True,
                    expected_generation=self._account_generation,
                )
                return
            if error.code in {"access_denied", "needs_login"}:
                failed = self.store.fail_media_download_job(
                    job_id,
                    error=error.message,
                    error_code=error.code,
                    expected_claim_token=claim_token,
                    expected_generation=self._account_generation,
                )
                if failed:
                    self._record_operation(
                        "media_download",
                        "failed",
                        subject_type="message",
                        subject_id=f"{chat_id}/{message_id}",
                        error=error.to_public_dict() | {"attempts": attempts, "job_id": job_id},
                    )
                return
            base_delay = max(0.0, float(self.media_download.retry_delay_seconds))
            backoff = min(
                base_delay * (2 ** max(0, attempts - 1)),
                max(0.0, float(self.media_download.max_retry_delay_seconds)),
            )
            next_at = (datetime.now(dt_timezone.utc) + timedelta(seconds=backoff)).isoformat()
            result_status = self.store.retry_media_download_job(
                job_id,
                error=error.message,
                error_code=error.code,
                next_attempt_at=next_at,
                expected_claim_token=claim_token,
                preserve_attempt_budget=False,
                expected_generation=self._account_generation,
            )
            if result_status == "failed":
                self._record_operation(
                    "media_download",
                    "failed",
                    subject_type="message",
                    subject_id=f"{chat_id}/{message_id}",
                    error=error.to_public_dict() | {"attempts": attempts, "job_id": job_id},
                )
        finally:
            if heartbeat_task is not None and not heartbeat_task.done():
                heartbeat_task.cancel()
                await asyncio.gather(heartbeat_task, return_exceptions=True)
            if attempt_dir is not None:
                shutil.rmtree(attempt_dir, ignore_errors=True)


def _run_cleanup_in_thread(
    loop: asyncio.AbstractEventLoop,
    fn: Any,
    thread_done: threading.Event,
    async_done: asyncio.Event,
) -> bool:
    try:
        return bool(fn())
    finally:
        thread_done.set()
        if not loop.is_closed():
            try:
                loop.call_soon_threadsafe(async_done.set)
            except RuntimeError:
                pass


async def _await_shielded_task(task: asyncio.Task[Any]) -> None:
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        current = asyncio.current_task()
        if current is not None and current.cancelling() > 0:
            raise
    except Exception:
        pass


def _parse_staging_dir_name(name: str) -> tuple[str, int] | None:
    if not name.startswith(".part-"):
        return None
    body = name[len(".part-") :]
    job_id, sep, token_str = body.rpartition("-t")
    if not sep or not job_id or not token_str.isdigit():
        return None
    return job_id, int(token_str)

def _accepts_progress_callback(fn: Any) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    for param in sig.parameters.values():
        if param.kind == inspect.Parameter.VAR_KEYWORD or param.name == "progress_callback":
            return True
    return False


def _positive_int(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed >= 0 else None


def _photo_max_size_bytes(photo: Any) -> int | None:
    if photo is None:
        return None
    best = 0
    for item in getattr(photo, "sizes", None) or ():
        s = _positive_int(getattr(item, "size", None))
        if s is not None and s > best:
            best = s
        nested = getattr(item, "sizes", None)
        if isinstance(nested, (list, tuple)):
            for sub in nested:
                sub_s = _positive_int(sub)
                if sub_s is not None and sub_s > best:
                    best = sub_s
    return best if best > 0 else None


def _message_media_size_bytes(message: Any) -> int | None:
    media = getattr(message, "media", None)
    if media is None:
        return None
    # Telethon download_media() on MessageMediaWebPage selects `webpage.document or webpage.photo`,
    # whereas Message.file prefers `webpage.photo`. Resolve the exact downloadable attachment first.
    if type(media).__name__ == "MessageMediaWebPage":
        webpage = getattr(media, "webpage", None)
        if type(webpage).__name__ != "WebPage":
            return None
        web_doc = getattr(webpage, "document", None)
        if web_doc is not None:
            return _positive_int(getattr(web_doc, "size", None))
        return _photo_max_size_bytes(getattr(webpage, "photo", None))

    for candidate in (media, getattr(media, "document", None)):
        if candidate is None:
            continue
        candidate_size = _positive_int(getattr(candidate, "size", None))
        if candidate_size is not None:
            return candidate_size

    photo = media if type(media).__name__ == "Photo" else getattr(media, "photo", None)
    photo_size = _photo_max_size_bytes(photo)
    if photo_size is not None:
        return photo_size

    file_info = getattr(message, "file", None)
    if file_info is not None:
        return _positive_int(getattr(file_info, "size", None))
    return None


def _message_media_downloadable(message: Any, *, include_stickers: bool = False) -> bool:
    media = getattr(message, "media", None)
    if media is None:
        return False
    if _message_media_is_sticker_like(message) and not include_stickers:
        return False
    media_type = type(media).__name__
    downloadable_types = {
        "MessageMediaPhoto",
        "Photo",
        "MessageMediaDocument",
        "Document",
        "MessageMediaContact",
        "WebDocument",
        "WebDocumentNoProxy",
    }
    if media_type in downloadable_types:
        return True
    if media_type != "MessageMediaWebPage":
        return False
    webpage = getattr(media, "webpage", None)
    if type(webpage).__name__ != "WebPage":
        return False
    return bool(getattr(webpage, "document", None) or getattr(webpage, "photo", None))

def _exclusive_media_target_path(
    target_dir: Path,
    filename: str,
    *,
    job_id: str,
    claim_token: int,
    suffix_index: int = 0,
) -> Path:
    """Return a publish path inside a per-claim exclusive subdirectory while preserving the original filename."""
    clean_name = Path(filename).name if filename else ""
    if not clean_name or clean_name in {".", ".."}:
        clean_name = "media.bin"
    dir_name = f"{job_id}-t{claim_token}" if suffix_index == 0 else f"{job_id}-t{claim_token}-{suffix_index}"
    return target_dir / dir_name / clean_name
