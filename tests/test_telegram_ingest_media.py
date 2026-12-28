from __future__ import annotations

import asyncio
import errno
import json
import os
import sys
import tempfile
import threading
import time
import types
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from pathlib import Path
from unittest import mock

from tele_mess_core.archive import ArchiveStore
from tele_mess_core.config import BackfillConfig, MediaDownloadConfig, TelegramAccountConfig
from tele_mess_core.models import (
    AccountAuthRecord,
    AccountRecord,
    BackupPolicyRecord,
    CaptureCursorRecord,
    ChatRecord,
    MediaFileRecord,
    MessageRecord,
    OriginRecord,
    SOURCE_TELEGRAM,
    utc_now_iso,
)
from tele_mess_core.telegram.ingest import CaptureTarget, TelegramArchiveService
from _telegram_test_fixtures import (
    BlockingPagedBackfillClient,
    ChannelPrivateError,
    Document,
    DocumentAttributeCustomEmoji,
    DocumentAttributeSticker,
    FakeBackfillClient,
    FakeBackfillIterator,
    FakeEntity,
    FakeMediaClient,
    FakeMessage,
    FakePagedBackfillClient,
    FloodWaitError,
    MessageMediaDocument,
    MessageMediaWebPage,
    WebPage,
    WebPagePending,
    _TelegramIngestTestBase,
    _fake_topic_id,
)


class TelegramIngestMediaTest(_TelegramIngestTestBase):
    async def test_media_download_retry_stops_when_policy_disabled_mid_attempt(self) -> None:
        chat_id = -1098
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        attempts: list[int] = []
        service = TelegramArchiveService(
            TelegramAccountConfig(
                account_id="main",
                api_id=1,
                api_hash="hash",
                session_name="main",
                session_dir=Path(self.tmp.name),
            ),
            self.store,
            media_download=MediaDownloadConfig(retries=2, retry_delay_seconds=0),
        )

        class DisableOnFirstFailureMessage(FakeMessage):
            async def download_media(self, file: str) -> str:
                attempts.append(len(attempts) + 1)
                if len(attempts) == 1:
                    self.store_ref.set_backup_policy(
                        BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=False)
                    )
                    raise RuntimeError("transient media failure")
                path = Path(file) / "should-not-retry.bin"
                path.write_bytes(b"data")
                return str(path)

        msg = DisableOnFirstFailureMessage(96, chat_id, text="with media", media=MessageMediaDocument())
        msg.store_ref = self.store
        service.client = FakeMediaClient(msg)
        self.assertTrue(await service._store_message(msg, event_type="new"))
        await service.process_pending_media_downloads()
        self.assertEqual(attempts, [1])
        self.assertEqual(self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=96), [])
        jobs = self.store.list_media_download_jobs(account_id="main")
        self.assertEqual(jobs[0]["status"], "canceled")

    async def test_failed_and_policy_rejected_media_downloads_leave_no_partial_or_published_files(self) -> None:
        chat_id = -1097
        target_dir = self.store.database_path.parent / "media" / "main" / str(chat_id)
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        service = TelegramArchiveService(
            TelegramAccountConfig(
                account_id="main",
                api_id=1,
                api_hash="hash",
                session_name="main",
                session_dir=Path(self.tmp.name),
            ),
            self.store,
            media_download=MediaDownloadConfig(retries=2, retry_delay_seconds=0),
        )
        client = FakeMediaClient()
        service.client = client

        # 1) Partial write before failure leaves zero files or staging directories behind.
        class PartialFailMessage(FakeMessage):
            async def download_media(self, file: str) -> str:
                partial = Path(file) / "partial.bin"
                partial.write_bytes(b"half-written")
                self.store_ref.set_backup_policy(
                    BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=False)
                )
                raise RuntimeError("interrupted mid-transfer")

        msg1 = PartialFailMessage(97, chat_id, text="partial fail", media=MessageMediaDocument())
        msg1.store_ref = self.store
        client.add(msg1)
        self.assertTrue(await service._store_message(msg1, event_type="new"))
        await service.process_pending_media_downloads()
        self.assertEqual(self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=97), [])
        self.assertEqual(list(target_dir.iterdir()), [])

        # 2) Policy disabled concurrently right before atomic publish leaves zero files and zero media rows.
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )

        class DisableBeforePublishMessage(FakeMessage):
            async def download_media(self, file: str) -> str:
                staged = Path(file) / "finished.bin"
                staged.write_bytes(b"complete-bytes")
                self.store_ref.set_backup_policy(
                    BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=False)
                )
                return str(staged)

        msg2 = DisableBeforePublishMessage(98, chat_id, text="disabled before publish", media=MessageMediaDocument())
        msg2.store_ref = self.store
        client.add(msg2)
        self.assertTrue(await service._store_message(msg2, event_type="new"))
        await service.process_pending_media_downloads()
        self.assertEqual(self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=98), [])
        self.assertEqual(list(target_dir.iterdir()), [])
        self.assertFalse(self.store._conn.in_transaction)

        # 3) Fault during stat() before atomic replace leaves zero files in target_dir and zero DB rows.
        from unittest import mock

        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        orig_stat = Path.stat

        def failing_stat(path_self: Path, *args, **kwargs):
            if path_self.name == "stat-fail.bin":
                raise OSError(5, "Input/output error")
            return orig_stat(path_self, *args, **kwargs)

        class StatFailMessage(FakeMessage):
            async def download_media(self, file: str) -> str:
                staged = Path(file) / "stat-fail.bin"
                staged.write_bytes(b"complete-bytes")
                return str(staged)

        msg3 = StatFailMessage(99, chat_id, text="stat fail", media=MessageMediaDocument())
        client.add(msg3)
        self.assertTrue(await service._store_message(msg3, event_type="new"))
        with mock.patch.object(Path, "stat", failing_stat):
            await service.process_pending_media_downloads()
        self.assertEqual(self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=99), [])
        self.assertEqual(list(target_dir.iterdir()), [])
        self.assertFalse(self.store._conn.in_transaction)

        # 4) Fault during DB insert after atomic replace rolls back both DB row and published file.
        class DbFailMessage(FakeMessage):
            async def download_media(self, file: str) -> str:
                staged = Path(file) / "db-fail.bin"
                staged.write_bytes(b"complete-bytes")
                return str(staged)

        msg4 = DbFailMessage(100, chat_id, text="db fail", media=MessageMediaDocument())
        client.add(msg4)
        self.assertTrue(await service._store_message(msg4, event_type="new"))
        with mock.patch.object(
            self.store,
            "_upsert_media_file_row_unlocked",
            side_effect=RuntimeError("simulated sqlite insert error"),
        ):
            await service.process_pending_media_downloads()
        self.assertEqual(self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=100), [])
        self.assertEqual(list(target_dir.iterdir()), [])
        self.assertFalse(self.store._conn.in_transaction)

    async def test_media_download_flood_wait_preserves_attempt_budget_and_permanent_error_fails_immediately(self) -> None:
        class FloodWaitError(RuntimeError):
            def __init__(self, seconds: int) -> None:
                super().__init__(f"A wait of {seconds} seconds is required")
                self.seconds = seconds

        class ChannelPrivateError(RuntimeError):
            pass

        chat_id = -1095
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )

        class FloodWaitMessage(FakeMessage):
            async def download_media(self, file: str) -> str:
                self.download_attempts += 1
                raise FloodWaitError(25)

        class PrivateErrorMessage(FakeMessage):
            async def download_media(self, file: str) -> str:
                self.download_attempts += 1
                raise ChannelPrivateError("private channel")

        flood_msg = FloodWaitMessage(111, chat_id, media=MessageMediaDocument())
        priv_msg = PrivateErrorMessage(112, chat_id, media=MessageMediaDocument())
        self.service.client = FakeMediaClient(flood_msg, priv_msg)

        self.assertTrue(await self.service._store_message(flood_msg, event_type="new"))
        self.assertTrue(await self.service._store_message(priv_msg, event_type="new"))
        await self.service.process_pending_media_downloads()

        jobs_by_msg = {
            job["message_id"]: job
            for job in self.store.list_media_download_jobs(account_id="main")
        }
        self.assertEqual(jobs_by_msg[111]["status"], "retry")
        self.assertEqual(jobs_by_msg[111]["attempts"], 0)
        self.assertEqual(jobs_by_msg[111]["error_code"], "flood_wait")
        self.assertIsNotNone(jobs_by_msg[111]["next_attempt_at"])
        self.assertEqual(flood_msg.download_attempts, 1)

        self.assertEqual(jobs_by_msg[112]["status"], "failed")
        self.assertEqual(jobs_by_msg[112]["attempts"], 1)
        self.assertEqual(jobs_by_msg[112]["error_code"], "access_denied")
        self.assertEqual(priv_msg.download_attempts, 1)
        state = self.store.state()
        self.assertEqual(state["media_download_pending"], 1)
        self.assertEqual(state["media_download_failed"], 1)

    async def test_media_worker_graceful_shutdown_releases_job_without_spending_attempt_or_leaving_part_files(self) -> None:
        chat_id = -1094
        target_dir = self.store.database_path.parent / "media" / "main" / str(chat_id)
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        started = asyncio.Event()
        release_blocker = asyncio.Event()
        allow_complete = False

        class BlockingMediaMessage(FakeMessage):
            async def download_media(self, file: str) -> str:
                self.download_attempts += 1
                part = Path(file) / "video.mp4"
                part.write_bytes(b"partial-chunk")
                if not allow_complete:
                    started.set()
                    await release_blocker.wait()
                return str(part)

        msg = BlockingMediaMessage(113, chat_id, media=MessageMediaDocument())

        class ActivatableClient(FakeMediaClient):
            def on(self, event_builder: object):
                return lambda fn: fn

            async def is_user_authorized(self) -> bool:
                return True

            def is_connected(self) -> bool:
                return True

            def iter_messages(self, cid: int, **kwargs):
                return FakeBackfillIterator(messages=[])

            async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                if ids is not None:
                    return await super().get_messages(cid, ids=ids, **kwargs)
                return []

        client = ActivatableClient(msg)
        await self.service.activate(client)
        self.assertTrue(await self.service._store_message(msg, event_type="new"))
        await asyncio.wait_for(started.wait(), timeout=2.0)

        # Graceful shutdown cancels worker, removes .part-* dir, and releases job without spending attempt.
        await self.service.stop()
        self.assertEqual(list(target_dir.iterdir()), [])
        jobs = self.store.list_media_download_jobs(account_id="main")
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["status"], "retry")
        self.assertEqual(jobs[0]["attempts"], 0)
        self.assertEqual(jobs[0]["claim_token"], 1)
        self.assertEqual(jobs[0]["error_code"], "worker_stopped")

        # Subsequent claim uses monotonic claim_token=2 and completes cleanly.
        allow_complete = True
        self.assertEqual(await self.service.process_pending_media_downloads(), 1)
        finished = self.store.get_media_download_job(jobs[0]["job_id"])
        assert finished is not None
        self.assertEqual(finished["status"], "completed")
        self.assertEqual(finished["attempts"], 1)
        self.assertEqual(finished["claim_token"], 2)
        self.assertEqual(len(self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=113)), 1)

    async def test_media_download_cancels_when_message_deleted_or_topic_archived_while_queued(self) -> None:
        from tele_mess_core.models import OriginRecord

        forum_id = -1093
        self.store.upsert_origin(OriginRecord(SOURCE_TELEGRAM, "main", forum_id, "group", title="Forum", is_forum=True))
        self.store.upsert_origin(
            OriginRecord(SOURCE_TELEGRAM, "main", forum_id, "topic", topic_id=7, parent_origin_id=forum_id, title="T7")
        )
        self.store.upsert_origin(
            OriginRecord(SOURCE_TELEGRAM, "main", forum_id, "topic", topic_id=8, parent_origin_id=forum_id, title="T8")
        )
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", forum_id, enabled=True, download_media=True)
        )
        msg_del = FakeMessage(
            120,
            forum_id,
            media=MessageMediaDocument(),
            reply_to=SimpleNamespace(reply_to_top_id=7),
        )
        msg_arch = FakeMessage(
            121,
            forum_id,
            media=MessageMediaDocument(),
            reply_to=SimpleNamespace(reply_to_top_id=8),
        )
        client = FakeMediaClient(msg_del, msg_arch)
        self.service.client = client

        self.assertTrue(await self.service._store_message(msg_del, event_type="new"))
        self.assertTrue(await self.service._store_message(msg_arch, event_type="new"))
        self.assertEqual(self.store.state()["media_download_pending"], 2)

        # Deleting msg 120 immediately cancels its pending job in SQLite.
        self.store.mark_deleted(SOURCE_TELEGRAM, forum_id, [120], account_id="main")
        # Archiving topic 8 causes worker to cancel msg 121 without calling Telegram.
        self.store.archive_origin(SOURCE_TELEGRAM, "main", forum_id, topic_id=8, archived=True)
        await self.service.process_pending_media_downloads()

        jobs_by_msg = {
            job["message_id"]: job
            for job in self.store.list_media_download_jobs(account_id="main")
        }
        self.assertEqual(jobs_by_msg[120]["status"], "canceled")
        self.assertEqual(jobs_by_msg[120]["error_code"], "message_deleted")
        self.assertEqual(jobs_by_msg[121]["status"], "canceled")
        self.assertEqual(jobs_by_msg[121]["error_code"], "policy_disabled")
        self.assertEqual(client.refresh_calls, [])
        self.assertEqual(self.store.state()["media_download_pending"], 0)

    async def test_media_worker_survives_sqlite_lock_on_retry_write_and_recovers_after_unlock(self) -> None:
        import sqlite3
        from unittest import mock

        chat_id = -1092
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        service = TelegramArchiveService(
            TelegramAccountConfig(
                account_id="main",
                api_id=1,
                api_hash="hash",
                session_name="main",
                session_dir=Path(self.tmp.name),
            ),
            self.store,
            media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0, stale_seconds=0.15),
        )
        msg1 = FakeMessage(201, chat_id, media=MessageMediaDocument(), fail_download_times=1)
        msg2 = FakeMessage(202, chat_id, media=MessageMediaDocument())

        class LiveClient(FakeMediaClient):
            def on(self, event_builder: object):
                return lambda fn: fn

            async def is_user_authorized(self) -> bool:
                return True

            def is_connected(self) -> bool:
                return True

            def iter_messages(self, cid: int, **kwargs):
                return FakeBackfillIterator(messages=[])

            async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                if ids is not None:
                    return await super().get_messages(cid, ids=ids, **kwargs)
                return []

        client = LiveClient(msg1, msg2)
        orig_retry = self.store.retry_media_download_job
        lock_once = {"raised": False}

        def flaky_retry(*args, **kwargs):
            if not lock_once["raised"]:
                lock_once["raised"] = True
                raise sqlite3.OperationalError("database is locked")
            return orig_retry(*args, **kwargs)

        try:
            with mock.patch.object(self.store, "retry_media_download_job", side_effect=flaky_retry):
                await service.activate(client)
                self.assertTrue(await service._store_message(msg1, event_type="new"))
                # Wait until the simulated SQLite lock error fires inside the worker.
                deadline = asyncio.get_running_loop().time() + 3.0
                while not lock_once["raised"] and asyncio.get_running_loop().time() < deadline:
                    await asyncio.sleep(0.02)
                self.assertTrue(lock_once["raised"])
                # Worker task must still be alive; enqueue msg2 and wake worker.
                self.assertIsNotNone(service._media_worker_task)
                assert service._media_worker_task is not None
                self.assertFalse(service._media_worker_task.done())
                self.assertTrue(await service._store_message(msg2, event_type="new"))

                # Wait for both msg2 (new) and msg1 (stale lease reclaim after 0.15s) to complete.
                deadline = asyncio.get_running_loop().time() + 4.0
                while asyncio.get_running_loop().time() < deadline:
                    files = self.store.list_media_files(account_id="main", chat_id=chat_id)
                    if {item["message_id"] for item in files} == {201, 202}:
                        break
                    await asyncio.sleep(0.05)
                files = self.store.list_media_files(account_id="main", chat_id=chat_id)
                self.assertEqual({item["message_id"] for item in files}, {201, 202})
        finally:
            await service.stop()

    async def test_edited_message_replaces_existing_media_and_removes_superseded_file(self) -> None:
        chat_id = -1091
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )

        class VersionedMediaMessage(FakeMessage):
            def __init__(self, *args, filename: str, payload: bytes, **kwargs):
                super().__init__(*args, **kwargs)
                self._filename = filename
                self._payload = payload

            async def download_media(self, file: str) -> str:
                self.download_attempts += 1
                path = Path(file) / self._filename
                path.write_bytes(self._payload)
                return str(path)

        v1 = VersionedMediaMessage(
            210,
            chat_id,
            text="original",
            media=MessageMediaDocument(),
            filename="photo.bin",
            payload=b"old-v1",
        )
        client = FakeMediaClient(v1)
        self.service.client = client

        self.assertTrue(await self.service._store_message(v1, event_type="new"))
        await self.service.process_pending_media_downloads()
        files_v1 = self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=210)
        self.assertEqual(len(files_v1), 1)
        old_path = Path(files_v1[0]["file_path"])
        self.assertEqual(old_path.read_bytes(), b"old-v1")

        # Edit message with a replacement attachment and newer edit_date.
        v2 = VersionedMediaMessage(
            210,
            chat_id,
            text="edited caption",
            media=MessageMediaDocument(),
            filename="photo.bin",
            payload=b"replaced-v2-bytes",
        )
        v2.edit_date = datetime(2026, 4, 2, 12, 0, tzinfo=timezone.utc)
        client.add(v2)
        self.assertTrue(await self.service._store_message(v2, event_type="edit"))
        await self.service.process_pending_media_downloads()

        self.assertEqual(v2.download_attempts, 1)
        files_v2 = self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=210)
        self.assertEqual(len(files_v2), 1)
        new_path = Path(files_v2[0]["file_path"])
        self.assertEqual(new_path.read_bytes(), b"replaced-v2-bytes")
        self.assertEqual(files_v2[0]["file_size"], len(b"replaced-v2-bytes"))
        if new_path != old_path:
            self.assertFalse(old_path.exists())

    async def test_crash_recovery_cleans_up_leftover_part_dir_and_uncommitted_published_file(self) -> None:
        chat_id = -1090
        target_dir = self.store.database_path.parent / "media" / "main" / str(chat_id)
        target_dir.mkdir(parents=True, exist_ok=True)
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        msg = FakeMessage(220, chat_id, media=MessageMediaDocument())
        self.service.client = FakeMediaClient(msg)

        self.assertTrue(await self.service._store_message(msg, event_type="new"))
        claimed = self.store.claim_media_download_job("main")
        assert claimed is not None
        job_id = claimed["job_id"]

        # Simulate crash leaving both a job-scoped staging dir AND an uncommitted os.replace target file.
        stale_part_dir = target_dir / f".part-{job_id}-t1"
        stale_part_dir.mkdir(parents=True, exist_ok=True)
        (stale_part_dir / "half.bin").write_bytes(b"half")
        orphan_dir = target_dir / f"{job_id}-t1"
        orphan_dir.mkdir(parents=True, exist_ok=True)
        orphan_published = orphan_dir / f"{msg.id}.bin"
        orphan_published.write_bytes(b"uncommitted-crash-file")
        self.assertEqual(
            self.store.record_media_download_pending_path(
                job_id,
                expected_claim_token=1,
                pending_file_path=str(orphan_published),
            ),
            "ok",
        )
        # Backdate lease to simulate restart after crash.
        self.store._conn.execute(
            "UPDATE media_download_jobs SET updated_at = '2020-01-01T00:00:00+00:00' WHERE job_id = ?",
            (job_id,),
        )
        self.store._conn.commit()

        await self.service.process_pending_media_downloads()

        self.assertFalse(stale_part_dir.exists())
        self.assertFalse(orphan_published.exists())
        self.assertFalse(orphan_dir.exists())
        files = self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=220)
        self.assertEqual(len(files), 1)
        published_path = Path(files[0]["file_path"])
        final_job = self.store.get_media_download_job(job_id)
        assert final_job is not None
        self.assertGreater(final_job["claim_token"], 1)
        self.assertEqual(published_path, target_dir / f"{job_id}-t{final_job['claim_token']}" / f"{msg.id}.bin")
        self.assertEqual(published_path.read_bytes(), b"media")
        # Exactly one exclusive publish dir remains on disk — zero leftover .part dirs or uncommitted crash files.
        self.assertEqual(list(target_dir.iterdir()), [published_path.parent])

    async def test_media_worker_heartbeats_during_slow_get_messages_preventing_stale_expiry(self) -> None:
        chat_id = -1089
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        service = TelegramArchiveService(
            TelegramAccountConfig(
                account_id="main",
                api_id=1,
                api_hash="hash",
                session_name="main",
                session_dir=Path(self.tmp.name),
            ),
            self.store,
            media_download=MediaDownloadConfig(max_attempts=1, retry_delay_seconds=0, stale_seconds=0.3),
        )
        msg = FakeMessage(230, chat_id, media=MessageMediaDocument())
        entered_rpc = asyncio.Event()

        class SlowRefreshClient(FakeMediaClient):
            async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                if ids is not None:
                    entered_rpc.set()
                    await asyncio.sleep(0.55)
                return await super().get_messages(cid, ids=ids, **kwargs)

        service.client = SlowRefreshClient(msg)
        self.assertTrue(await service._store_message(msg, event_type="new"))

        second_store = ArchiveStore(self.store.database_path)
        second_store.initialize()
        try:
            drain_task = asyncio.create_task(service.process_pending_media_downloads())
            await asyncio.wait_for(entered_rpc.wait(), timeout=1.0)
            # Wait longer than stale_seconds while get_messages() is still running.
            await asyncio.sleep(0.42)
            # Second connection must NOT consider the active claim stale or transition it to failed.
            self.assertIsNone(second_store.claim_media_download_job("main", stale_seconds=0.3))
            jobs_mid = second_store.list_media_download_jobs(account_id="main")
            self.assertEqual(jobs_mid[0]["status"], "downloading")

            await asyncio.wait_for(drain_task, timeout=2.0)
            files = self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=230)
            self.assertEqual(len(files), 1)
            self.assertEqual(self.store.state()["media_download_failed"], 0)
        finally:
            second_store.close()

    async def test_media_completion_emits_incremental_sync_event_for_after_cursor(self) -> None:
        chat_id = -1088
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        msg = FakeMessage(240, chat_id, text="async photo", media=MessageMediaDocument())
        self.service.client = FakeMediaClient(msg)

        self.assertTrue(await self.service._store_message(msg, event_type="new"))
        first_page = self.store.list_messages_after(after_event_seq=0)
        self.assertEqual(len(first_page["items"]), 1)
        cursor_before_download = first_page["next_cursor"]
        self.assertEqual(self.store.state()["last_event_seq"], cursor_before_download)

        await self.service.process_pending_media_downloads()

        self.assertGreater(self.store.state()["last_event_seq"], cursor_before_download)
        next_page = self.store.list_messages_after(after_event_seq=cursor_before_download)
        self.assertEqual(len(next_page["items"]), 1)
        self.assertEqual(next_page["items"][0]["message_id"], 240)
        events = self.store.list_events(after=cursor_before_download)["items"]
        self.assertEqual(events[0]["event_type"], "media_ready")
        media_map = self.store.list_media_files_for_messages(next_page["items"])
        self.assertEqual(len(media_map[(SOURCE_TELEGRAM, "main", chat_id, 240)]), 1)

    async def test_concurrent_same_filename_downloads_publish_to_exclusive_paths_without_overwrite(self) -> None:
        chat_id = -1087
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        both_started = asyncio.Event()
        release_both = asyncio.Event()
        started_count = 0

        class CoordinatedMessage(FakeMessage):
            def __init__(self, msg_id: int, payload: bytes) -> None:
                super().__init__(msg_id, chat_id, text=f"msg {msg_id}", media=MessageMediaDocument())
                self._payload = payload

            async def download_media(self, file: str) -> str:
                nonlocal started_count
                started_count += 1
                if started_count == 2:
                    both_started.set()
                await asyncio.wait_for(release_both.wait(), timeout=2.0)
                path = Path(file) / "report.bin"
                path.write_bytes(self._payload)
                return str(path)

        msg1 = CoordinatedMessage(301, b"payload-301")
        msg2 = CoordinatedMessage(302, b"payload-302")
        self.assertTrue(await self.service._store_message(msg1, event_type="new"))
        self.assertTrue(await self.service._store_message(msg2, event_type="new"))

        store_a = ArchiveStore(self.store.database_path)
        store_b = ArchiveStore(self.store.database_path)
        store_a.initialize()
        store_b.initialize()
        try:
            svc_a = TelegramArchiveService(self.config, store_a, media_download=MediaDownloadConfig(retries=2, retry_delay_seconds=0))
            svc_b = TelegramArchiveService(self.config, store_b, media_download=MediaDownloadConfig(retries=2, retry_delay_seconds=0))
            svc_a.client = FakeMediaClient(msg1, msg2)
            svc_b.client = FakeMediaClient(msg1, msg2)

            task_a = asyncio.create_task(svc_a.process_pending_media_downloads(max_jobs=1))
            task_b = asyncio.create_task(svc_b.process_pending_media_downloads(max_jobs=1))
            await asyncio.wait_for(both_started.wait(), timeout=2.0)
            release_both.set()
            await asyncio.gather(task_a, task_b)

            files = self.store.list_media_files(account_id="main", chat_id=chat_id)
            by_msg = {item["message_id"]: Path(item["file_path"]) for item in files}
            self.assertEqual(set(by_msg), {301, 302})
            self.assertNotEqual(by_msg[301], by_msg[302])
            self.assertEqual(by_msg[301].read_bytes(), b"payload-301")
            self.assertEqual(by_msg[302].read_bytes(), b"payload-302")
        finally:
            store_a.close()
            store_b.close()

    async def test_late_older_edit_does_not_cancel_or_regress_newer_attachment_job(self) -> None:
        chat_id = -1086
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )

        class PayloadMessage(FakeMessage):
            def __init__(self, msg_id: int, *, payload: bytes | None, edit_dt: datetime | None) -> None:
                super().__init__(
                    msg_id,
                    chat_id,
                    text="body",
                    media=MessageMediaDocument() if payload is not None else None,
                )
                self.edit_date = edit_dt
                self._payload = payload

            async def download_media(self, file: str) -> str:
                assert self._payload is not None
                path = Path(file) / "doc.bin"
                path.write_bytes(self._payload)
                return str(path)

        v2 = PayloadMessage(310, payload=b"newest-v2", edit_dt=datetime(2026, 4, 2, 12, 0, tzinfo=timezone.utc))
        late_no_media = PayloadMessage(310, payload=None, edit_dt=datetime(2026, 4, 2, 11, 0, tzinfo=timezone.utc))
        late_with_media = PayloadMessage(310, payload=b"stale-v1", edit_dt=datetime(2026, 4, 2, 11, 30, tzinfo=timezone.utc))

        self.service.client = FakeMediaClient(v2)
        self.assertTrue(await self.service._store_message(v2, event_type="edit"))
        # Late edit without media must NOT cancel the newer job.
        self.assertTrue(await self.service._store_message(late_no_media, event_type="edit"))
        # Late edit with media must NOT regress target_edited_at to 11:30.
        self.assertTrue(await self.service._store_message(late_with_media, event_type="edit"))

        jobs = self.store.list_media_download_jobs(account_id="main")
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["status"], "pending")
        self.assertEqual(jobs[0]["target_edited_at"], "2026-04-02T12:00:00+00:00")

        await self.service.process_pending_media_downloads()
        finished = self.store.get_media_download_job(jobs[0]["job_id"])
        assert finished is not None
        self.assertEqual(finished["status"], "completed")
        files = self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=310)
        self.assertEqual(len(files), 1)
        self.assertEqual(Path(files[0]["file_path"]).read_bytes(), b"newest-v2")

    async def test_exhausted_stale_crash_and_transient_unlink_failure_clean_up_on_retry(self) -> None:
        from unittest import mock

        chat_id = -1085
        target_dir = self.store.database_path.parent / "media" / "main" / str(chat_id)
        target_dir.mkdir(parents=True, exist_ok=True)
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        service = TelegramArchiveService(
            self.config,
            self.store,
            media_download=MediaDownloadConfig(max_attempts=1, retry_delay_seconds=0, stale_seconds=60.0),
        )
        msg = FakeMessage(320, chat_id, media=MessageMediaDocument())
        service.client = FakeMediaClient(msg)

        self.assertTrue(await service._store_message(msg, event_type="new"))
        claimed = self.store.claim_media_download_job("main", stale_seconds=60.0)
        assert claimed is not None
        job_id = claimed["job_id"]
        part_dir = target_dir / f".part-{job_id}-t1"
        part_dir.mkdir(parents=True, exist_ok=True)
        (part_dir / "part.bin").write_bytes(b"half")
        orphan_dir = target_dir / f"{job_id}-t1"
        orphan_dir.mkdir(parents=True, exist_ok=True)
        orphan_file = orphan_dir / "320.bin"
        orphan_file.write_bytes(b"uncommitted")
        self.assertEqual(
            self.store.record_media_download_pending_path(
                job_id,
                expected_claim_token=1,
                pending_file_path=str(orphan_file),
            ),
            "ok",
        )

        # Restart BEFORE lease expires: startup cleanup must NOT touch active lease artifacts.
        service._cleanup_orphan_media_artifacts()
        self.assertTrue(part_dir.exists())
        self.assertTrue(orphan_file.exists())

        # Now expire the lease on the final attempt (attempts == max_attempts == 1).
        self.store._conn.execute(
            "UPDATE media_download_jobs SET updated_at = '2020-01-01T00:00:00+00:00' WHERE job_id = ?",
            (job_id,),
        )
        self.store._conn.commit()

        # First cleanup pass hits transient unlink PermissionError -> pending_file_path stays recorded in DB!
        orig_unlink = Path.unlink

        def flaky_unlink(path_self: Path, *args, **kwargs):
            if path_self == orphan_file:
                raise PermissionError("busy file")
            return orig_unlink(path_self, *args, **kwargs)

        with mock.patch.object(Path, "unlink", flaky_unlink):
            self.assertEqual(await service.process_pending_media_downloads(), 0)
        job_after_err = self.store.get_media_download_job(job_id)
        assert job_after_err is not None
        self.assertEqual(job_after_err["status"], "failed")
        self.assertEqual(job_after_err["pending_file_path"], str(orphan_file))
        self.assertTrue(orphan_file.exists())
        self.assertFalse(part_dir.exists())

        # Next cleanup pass succeeds and removes the orphan file and clears pending_file_path.
        self.assertEqual(await service.process_pending_media_downloads(), 0)
        job_after_ok = self.store.get_media_download_job(job_id)
        assert job_after_ok is not None
        self.assertIsNone(job_after_ok["pending_file_path"])
        self.assertEqual(list(target_dir.iterdir()), [])

    async def test_idle_worker_retries_failed_cleanup_and_reclaim_preserves_uncleaned_pending_path(self) -> None:
        from unittest import mock

        chat_id = -1083
        target_dir = self.store.database_path.parent / "media" / "main" / str(chat_id)
        target_dir.mkdir(parents=True, exist_ok=True)
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        service = TelegramArchiveService(
            self.config,
            self.store,
            media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
        )
        msg1 = FakeMessage(340, chat_id, media=MessageMediaDocument())
        client = FakeMediaClient(msg1)
        service.client = client

        # Part A: Reclaimed job with uncleaned pending_file_path does NOT overwrite pending_file_path or download.
        self.assertTrue(await service._store_message(msg1, event_type="new"))
        claimed1 = self.store.claim_media_download_job("main", stale_seconds=60.0)
        assert claimed1 is not None
        job1_id = claimed1["job_id"]
        orphan1_dir = target_dir / f"{job1_id}-t1"
        orphan1_dir.mkdir(parents=True, exist_ok=True)
        orphan1 = orphan1_dir / "340.bin"
        orphan1.write_bytes(b"stale-uncleaned")
        self.assertEqual(
            self.store.record_media_download_pending_path(
                job1_id,
                expected_claim_token=1,
                pending_file_path=str(orphan1),
            ),
            "ok",
        )
        self.store._conn.execute(
            "UPDATE media_download_jobs SET updated_at = '2020-01-01T00:00:00+00:00' WHERE job_id = ?",
            (job1_id,),
        )
        self.store._conn.commit()

        orig_unlink = Path.unlink

        def fail_orphan1(path_self: Path, *args, **kwargs):
            if path_self == orphan1:
                raise PermissionError("locked file")
            return orig_unlink(path_self, *args, **kwargs)

        with mock.patch.object(Path, "unlink", fail_orphan1):
            await service.process_pending_media_downloads(max_jobs=1)
        job1_mid = self.store.get_media_download_job(job1_id)
        assert job1_mid is not None
        self.assertEqual(job1_mid["status"], "retry")
        self.assertEqual(job1_mid["pending_file_path"], str(orphan1))
        self.assertEqual(msg1.download_attempts, 0)
        self.assertTrue(orphan1.exists())

        # Once unlink error clears, reclaim cleans orphan1 and completes cleanly.
        self.store._conn.execute(
            "UPDATE media_download_jobs SET next_attempt_at = '2020-01-01T00:00:00+00:00' WHERE job_id = ?",
            (job1_id,),
        )
        self.store._conn.commit()
        await service.process_pending_media_downloads()
        self.assertFalse(orphan1.exists())
        self.assertEqual(len(self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=340)), 1)

        # Part B: Idle worker automatically retries failed cleanup on bounded backoff without external wakeup.
        msg2 = FakeMessage(341, chat_id, media=MessageMediaDocument())
        self.assertTrue(await service._store_message(msg2, event_type="new"))
        claimed2 = self.store.claim_media_download_job("main", stale_seconds=60.0)
        assert claimed2 is not None
        job2_id = claimed2["job_id"]
        orphan2_dir = target_dir / f"{job2_id}-t1"
        orphan2_dir.mkdir(parents=True, exist_ok=True)
        orphan2 = orphan2_dir / "341.bin"
        orphan2.write_bytes(b"exhausted-orphan")
        self.assertEqual(
            self.store.record_media_download_pending_path(
                job2_id,
                expected_claim_token=1,
                pending_file_path=str(orphan2),
            ),
            "ok",
        )
        self.store._conn.execute(
            "UPDATE media_download_jobs SET attempts = max_attempts, updated_at = '2020-01-01T00:00:00+00:00' WHERE job_id = ?",
            (job2_id,),
        )
        self.store._conn.commit()

        class IdleLiveClient(FakeMediaClient):
            def on(self, event_builder: object):
                return lambda fn: fn

            async def is_user_authorized(self) -> bool:
                return True

            def is_connected(self) -> bool:
                return True

            def iter_messages(self, cid: int, **kwargs):
                return FakeBackfillIterator(messages=[])

            async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                if ids is not None:
                    return await super().get_messages(cid, ids=ids, **kwargs)
                return []

        fail_counter = {"remaining": 2}

        def fail_twice_unlink(path_self: Path, *args, **kwargs):
            if path_self == orphan2 and fail_counter["remaining"] > 0:
                fail_counter["remaining"] -= 1
                raise PermissionError("temporary lock")
            return orig_unlink(path_self, *args, **kwargs)

        try:
            with mock.patch.object(Path, "unlink", fail_twice_unlink):
                await service.activate(IdleLiveClient())
                deadline = asyncio.get_running_loop().time() + 3.0
                while orphan2.exists() and asyncio.get_running_loop().time() < deadline:
                    await asyncio.sleep(0.03)
            self.assertFalse(orphan2.exists())
            job2_done = self.store.get_media_download_job(job2_id)
            assert job2_done is not None
            self.assertIsNone(job2_done["pending_file_path"])
        finally:
            await service.stop()

    async def test_long_250_byte_filename_and_legacy_file_collision_publish_cleanly_in_exclusive_subdir(self) -> None:
        chat_id = -1082
        target_dir = self.store.database_path.parent / "media" / "main" / str(chat_id)
        target_dir.mkdir(parents=True, exist_ok=True)
        # Pre-populate legacy flat files to prove zero collision with per-claim publish subdirectories.
        (target_dir / "report.bin").write_bytes(b"legacy-report")
        (target_dir / "report_m351_t1.bin").write_bytes(b"legacy-m351")
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        long_name = ("a" * 246) + ".bin"
        self.assertEqual(len(long_name.encode("utf-8")), 250)

        class NamedMessage(FakeMessage):
            def __init__(self, msg_id: int, filename: str, payload: bytes) -> None:
                super().__init__(msg_id, chat_id, media=MessageMediaDocument())
                self._filename = filename
                self._payload = payload

            async def download_media(self, file: str) -> str:
                path = Path(file) / self._filename
                path.write_bytes(self._payload)
                return str(path)

        msg_long = NamedMessage(350, long_name, b"long-payload")
        msg_legacy = NamedMessage(351, "report.bin", b"new-report-payload")
        self.service.client = FakeMediaClient(msg_long, msg_legacy)

        self.assertTrue(await self.service._store_message(msg_long, event_type="new"))
        self.assertTrue(await self.service._store_message(msg_legacy, event_type="new"))
        await self.service.process_pending_media_downloads()

        files_by_msg = {
            item["message_id"]: Path(item["file_path"])
            for item in self.store.list_media_files(account_id="main", chat_id=chat_id)
        }
        self.assertEqual(set(files_by_msg), {350, 351})
        self.assertEqual(files_by_msg[350].name, long_name)
        self.assertEqual(files_by_msg[350].read_bytes(), b"long-payload")
        self.assertEqual(files_by_msg[351].name, "report.bin")
        self.assertEqual(files_by_msg[351].read_bytes(), b"new-report-payload")
        # Legacy flat files are completely untouched.
        self.assertEqual((target_dir / "report.bin").read_bytes(), b"legacy-report")
        self.assertEqual((target_dir / "report_m351_t1.bin").read_bytes(), b"legacy-m351")

    async def test_transient_cleanup_failure_preserves_download_attempt_budget(self) -> None:
        from unittest import mock

        chat_id = -1084
        target_dir = self.store.database_path.parent / "media" / "main" / str(chat_id)
        target_dir.mkdir(parents=True, exist_ok=True)
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        service = TelegramArchiveService(
            self.config,
            self.store,
            media_download=MediaDownloadConfig(max_attempts=2, retry_delay_seconds=0.01, stale_seconds=60.0),
        )
        msg = FakeMessage(360, chat_id, media=MessageMediaDocument())
        service.client = FakeMediaClient(msg)

        self.assertTrue(await service._store_message(msg, event_type="new"))
        claimed1 = self.store.claim_media_download_job("main", stale_seconds=60.0)
        assert claimed1 is not None
        job_id = claimed1["job_id"]
        orphan_dir = target_dir / f"{job_id}-t1"
        orphan_dir.mkdir(parents=True, exist_ok=True)
        orphan_file = orphan_dir / "360.bin"
        orphan_file.write_bytes(b"leftover")
        self.assertEqual(
            self.store.record_media_download_pending_path(
                job_id,
                expected_claim_token=1,
                pending_file_path=str(orphan_file),
            ),
            "ok",
        )
        self.store._conn.execute(
            "UPDATE media_download_jobs SET updated_at = '2020-01-01T00:00:00+00:00' WHERE job_id = ?",
            (job_id,),
        )
        self.store._conn.commit()

        # Fail ONLY the first unlink inside _execute_media_download_job on reclaim;
        # the second unlink inside retry_media_download_job succeeds.
        orig_unlink = Path.unlink
        fail_once = {"remaining": 1}

        def fail_first_unlink(path_self: Path, *args, **kwargs):
            if path_self == orphan_file and fail_once["remaining"] > 0:
                fail_once["remaining"] -= 1
                raise PermissionError("transient lock")
            return orig_unlink(path_self, *args, **kwargs)

        claimed2 = self.store.claim_media_download_job("main", stale_seconds=60.0)
        assert claimed2 is not None
        self.assertEqual(claimed2["attempts"], 2)
        with mock.patch.object(Path, "unlink", fail_first_unlink):
            await service._execute_media_download_job(claimed2)

        mid_job = self.store.get_media_download_job(job_id)
        assert mid_job is not None
        self.assertEqual(mid_job["status"], "retry")
        self.assertEqual(mid_job["attempts"], 1)
        self.assertIsNone(mid_job["pending_file_path"])
        self.assertEqual(msg.download_attempts, 0)
        self.assertFalse(orphan_file.exists())

        # Once due, the preserved final attempt downloads and completes cleanly.
        self.store._conn.execute(
            "UPDATE media_download_jobs SET next_attempt_at = '2020-01-01T00:00:00+00:00' WHERE job_id = ?",
            (job_id,),
        )
        self.store._conn.commit()
        await service.process_pending_media_downloads()

        final_job = self.store.get_media_download_job(job_id)
        assert final_job is not None
        self.assertEqual(final_job["status"], "completed")
        self.assertEqual(msg.download_attempts, 1)
        self.assertEqual(len(self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=360)), 1)

    async def test_concurrent_cleanup_does_not_remove_active_publish_directory_between_mkdir_and_replace(self) -> None:
        from unittest import mock

        chat_id = -1085
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        worker1 = TelegramArchiveService(
            self.config,
            self.store,
            media_download=MediaDownloadConfig(max_attempts=1, retry_delay_seconds=0.01, stale_seconds=60.0),
        )
        store2 = ArchiveStore(self.store.database_path)
        try:
            worker2 = TelegramArchiveService(
                self.config,
                store2,
                media_download=MediaDownloadConfig(max_attempts=1, retry_delay_seconds=0.01, stale_seconds=60.0),
            )
            msg = FakeMessage(361, chat_id, media=MessageMediaDocument())
            worker1.client = FakeMediaClient(msg)
            self.assertTrue(await worker1._store_message(msg, event_type="new"))

            orig_replace = os.replace
            ran_concurrent_cleanup = {"count": 0}

            def replace_with_concurrent_cleanup(src, dst):
                dst_path = Path(dst)
                self.assertTrue(dst_path.parent.is_dir())
                ran_concurrent_cleanup["count"] += 1
                worker2._cleanup_orphan_media_artifacts()
                self.assertTrue(dst_path.parent.is_dir())
                return orig_replace(src, dst)

            with mock.patch("tele_mess_core.telegram.ingest.os.replace", side_effect=replace_with_concurrent_cleanup):
                await worker1.process_pending_media_downloads()

            self.assertEqual(ran_concurrent_cleanup["count"], 1)
            files = self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=361)
            self.assertEqual(len(files), 1)
            self.assertTrue(Path(files[0]["file_path"]).exists())
            jobs = [
                j
                for j in self.store.list_media_download_jobs(account_id="main")
                if j["chat_id"] == chat_id and j["message_id"] == 361
            ]
            self.assertEqual(jobs[0]["status"], "completed")
        finally:
            store2.close()

    async def test_eacces_stat_and_unlink_preserves_pending_and_superseded_paths_for_retry(self) -> None:
        from unittest import mock

        chat_id = -1086
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        service = TelegramArchiveService(
            self.config,
            self.store,
            media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.01, stale_seconds=60.0),
        )

        # Part A: Both unlink and stat raising EACCES must NOT clear pending_file_path.
        msg_a = FakeMessage(370, chat_id, media=MessageMediaDocument())
        self.assertTrue(await service._store_message(msg_a, event_type="new"))
        claimed_a = self.store.claim_media_download_job("main", stale_seconds=60.0)
        assert claimed_a is not None
        job_a_id = claimed_a["job_id"]
        target_dir = self.store.database_path.parent / "media" / "main" / str(chat_id)
        orphan_a_dir = target_dir / f"{job_a_id}-t1"
        orphan_a_dir.mkdir(parents=True, exist_ok=True)
        orphan_a = orphan_a_dir / "370.bin"
        orphan_a.write_bytes(b"eacces-orphan")
        self.assertEqual(
            self.store.record_media_download_pending_path(
                job_a_id,
                expected_claim_token=1,
                pending_file_path=str(orphan_a),
            ),
            "ok",
        )
        self.store.fail_media_download_job(
            job_a_id,
            error="aborted",
            error_code="aborted",
            expected_claim_token=1,
        )
        # Re-attach orphan_a on the failed job to test cleanup_media_download_pending_path under EACCES on unlink+stat.
        orphan_a_dir.mkdir(parents=True, exist_ok=True)
        orphan_a.write_bytes(b"eacces-orphan")
        self.store._conn.execute(
            "UPDATE media_download_jobs SET pending_file_path = ? WHERE job_id = ?",
            (str(orphan_a), job_a_id),
        )
        self.store._conn.commit()

        orig_unlink = Path.unlink
        orig_stat = Path.stat

        def eacces_unlink(path_self: Path, *args, **kwargs):
            if path_self == orphan_a:
                raise PermissionError(errno.EACCES, "Permission denied", str(path_self))
            return orig_unlink(path_self, *args, **kwargs)

        def eacces_stat(path_self: Path, *args, **kwargs):
            if path_self == orphan_a:
                raise PermissionError(errno.EACCES, "Permission denied", str(path_self))
            return orig_stat(path_self, *args, **kwargs)

        with mock.patch.object(Path, "unlink", eacces_unlink), mock.patch.object(Path, "stat", eacces_stat):
            cleared, unlinked = self.store.cleanup_media_download_pending_path(
                job_a_id,
                expected_claim_token=1,
                require_downloading=False,
            )
            self.assertFalse(cleared)
            self.assertIsNone(unlinked)
        job_a_after = self.store.get_media_download_job(job_a_id)
        assert job_a_after is not None
        self.assertEqual(job_a_after["pending_file_path"], str(orphan_a))
        self.assertTrue(orphan_a.exists())

        # Once EACCES clears, orphan cleanup removes orphan_a and clears pending_file_path.
        self.assertFalse(service._cleanup_orphan_media_artifacts())
        self.assertFalse(orphan_a.exists())
        self.assertFalse(orphan_a_dir.exists())
        job_a_cleaned = self.store.get_media_download_job(job_a_id)
        assert job_a_cleaned is not None
        self.assertIsNone(job_a_cleaned["pending_file_path"])

        # Part B: Attachment replacement persists superseded path for retry when post-commit unlink fails with EACCES.
        class PayloadMessage(FakeMessage):
            def __init__(self, payload: bytes, edit_date: datetime | None = None) -> None:
                super().__init__(371, chat_id, media=MessageMediaDocument())
                self._payload = payload
                self.edit_date = edit_date

            async def download_media(self, file: str) -> str:
                path = Path(file) / "photo.bin"
                path.write_bytes(self._payload)
                return str(path)

        msg_v1 = PayloadMessage(b"v1-bytes")
        service.client = FakeMediaClient(msg_v1)
        self.assertTrue(await service._store_message(msg_v1, event_type="new"))
        await service.process_pending_media_downloads()
        v1_files = self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=371)
        self.assertEqual(len(v1_files), 1)
        v1_path = Path(v1_files[0]["file_path"])
        self.assertTrue(v1_path.exists())

        msg_v2 = PayloadMessage(b"v2-bytes", edit_date=datetime(2026, 3, 2, 12, 0, tzinfo=timezone.utc))
        service.client = FakeMediaClient(msg_v2)
        self.assertTrue(await service._store_message(msg_v2, event_type="edit"))

        def eacces_v1_unlink(path_self: Path, *args, **kwargs):
            if path_self == v1_path:
                raise PermissionError(errno.EACCES, "Permission denied", str(path_self))
            return orig_unlink(path_self, *args, **kwargs)

        def eacces_v1_stat(path_self: Path, *args, **kwargs):
            if path_self == v1_path:
                raise PermissionError(errno.EACCES, "Permission denied", str(path_self))
            return orig_stat(path_self, *args, **kwargs)

        with mock.patch.object(Path, "unlink", eacces_v1_unlink), mock.patch.object(Path, "stat", eacces_v1_stat):
            await service.process_pending_media_downloads(max_jobs=1)

        v2_files = self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=371)
        self.assertEqual(len(v2_files), 1)
        v2_path = Path(v2_files[0]["file_path"])
        self.assertEqual(v2_path.read_bytes(), b"v2-bytes")
        self.assertTrue(v1_path.exists())
        job_b = next(
            j
            for j in self.store.list_media_download_jobs(account_id="main")
            if j["chat_id"] == chat_id and j["message_id"] == 371
        )
        assert job_b is not None
        self.assertEqual(job_b["status"], "completed")
        self.assertEqual(job_b["pending_file_path"], str(v1_path))

        # Later cleanup pass retries and deletes the superseded v1 file and its empty directory.
        self.assertFalse(service._cleanup_orphan_media_artifacts())
        self.assertFalse(v1_path.exists())
        self.assertFalse(v1_path.parent.exists())
        job_b_cleaned = self.store.get_media_download_job(job_b["job_id"])
        assert job_b_cleaned is not None
        self.assertIsNone(job_b_cleaned["pending_file_path"])
        self.assertTrue(v2_path.exists())

    async def test_heartbeat_survives_transient_sqlite_lock_and_completes_publish(self) -> None:
        import sqlite3
        from unittest import mock

        chat_id = -1087
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        service = TelegramArchiveService(
            self.config,
            self.store,
            media_download=MediaDownloadConfig(max_attempts=1, retry_delay_seconds=0.05, stale_seconds=0.35),
        )
        store2 = ArchiveStore(self.store.database_path)
        try:
            other_claimed: list[dict | None] = []

            class SlowDownloadMessage(FakeMessage):
                async def download_media(self, file: str) -> str:
                    # Exceed stale_seconds so lease survival depends on heartbeat continuing after transient lock.
                    await asyncio.sleep(0.45)
                    other_claimed.append(store2.claim_media_download_job("main", stale_seconds=0.35))
                    await asyncio.sleep(0.10)
                    return await super().download_media(file)

            msg = SlowDownloadMessage(380, chat_id, media=MessageMediaDocument())
            service.client = FakeMediaClient(msg)
            self.assertTrue(await service._store_message(msg, event_type="new"))

            orig_heartbeat = self.store.heartbeat_media_download_job
            hb_calls = {"count": 0}

            def flaky_heartbeat(*args, **kwargs):
                hb_calls["count"] += 1
                if hb_calls["count"] == 1:
                    raise sqlite3.OperationalError("database is locked")
                return orig_heartbeat(*args, **kwargs)

            with mock.patch.object(self.store, "heartbeat_media_download_job", side_effect=flaky_heartbeat):
                await service.process_pending_media_downloads()

            self.assertGreaterEqual(hb_calls["count"], 2)
            self.assertEqual(other_claimed, [None])
            files = self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=380)
            self.assertEqual(len(files), 1)
            self.assertTrue(Path(files[0]["file_path"]).exists())
            job = next(
                j for j in self.store.list_media_download_jobs(account_id="main")
                if j["chat_id"] == chat_id and j["message_id"] == 380
            )
            self.assertEqual(job["status"], "completed")
        finally:
            store2.close()

    async def test_persistent_cleanup_failure_backs_off_exponentially_even_with_zero_retry_delay(self) -> None:
        from unittest import mock

        chat_id = -1088
        target_dir = self.store.database_path.parent / "media" / "main" / str(chat_id)
        target_dir.mkdir(parents=True, exist_ok=True)
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        service = TelegramArchiveService(
            self.config,
            self.store,
            media_download=MediaDownloadConfig(
                max_attempts=2,
                retry_delay_seconds=0.0,
                max_retry_delay_seconds=60.0,
                stale_seconds=60.0,
            ),
        )
        msg = FakeMessage(381, chat_id, media=MessageMediaDocument())
        service.client = FakeMediaClient(msg)
        self.assertTrue(await service._store_message(msg, event_type="new"))
        claimed1 = self.store.claim_media_download_job("main", stale_seconds=60.0)
        assert claimed1 is not None
        job_id = claimed1["job_id"]
        orphan_dir = target_dir / f"{job_id}-t1"
        orphan_dir.mkdir(parents=True, exist_ok=True)
        orphan = orphan_dir / "381.bin"
        orphan.write_bytes(b"stuck-file")
        self.assertEqual(
            self.store.record_media_download_pending_path(
                job_id,
                expected_claim_token=1,
                pending_file_path=str(orphan),
            ),
            "ok",
        )
        self.store._conn.execute(
            "UPDATE media_download_jobs SET updated_at = '2020-01-01T00:00:00+00:00' WHERE job_id = ?",
            (job_id,),
        )
        self.store._conn.commit()

        orig_unlink = Path.unlink

        def always_eacces(path_self: Path, *args, **kwargs):
            if path_self == orphan:
                raise PermissionError(errno.EACCES, "Permission denied", str(path_self))
            return orig_unlink(path_self, *args, **kwargs)

        delays: list[float] = []
        with mock.patch.object(Path, "unlink", always_eacces):
            for _ in range(4):
                claimed = self.store.claim_media_download_job("main", stale_seconds=60.0)
                assert claimed is not None
                before = datetime.now(timezone.utc)
                await service._execute_media_download_job(claimed)
                row = self.store.get_media_download_job(job_id)
                assert row is not None
                self.assertEqual(row["status"], "retry")
                self.assertEqual(row["attempts"], 1)
                self.assertEqual(row["pending_file_path"], str(orphan))
                due = datetime.fromisoformat(row["next_attempt_at"])
                delays.append((due - before).total_seconds())
                self.store._conn.execute(
                    "UPDATE media_download_jobs SET next_attempt_at = '2020-01-01T00:00:00+00:00' WHERE job_id = ?",
                    (job_id,),
                )
                self.store._conn.commit()

        self.assertEqual(msg.download_attempts, 0)
        self.assertGreater(delays[1], delays[0] * 1.5)
        self.assertGreater(delays[2], delays[1] * 1.5)
        self.assertGreater(delays[3], delays[2] * 1.5)
        self.assertGreaterEqual(delays[3], 0.35)

    async def test_idle_worker_picks_up_job_enqueued_by_separate_service_instance(self) -> None:
        chat_id = -1089
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        msg = FakeMessage(382, chat_id, media=MessageMediaDocument())

        class IdleCrossInstanceClient(FakeMediaClient):
            def on(self, event_builder: object):
                return lambda fn: fn

            async def is_user_authorized(self) -> bool:
                return True

            def is_connected(self) -> bool:
                return True

            def iter_messages(self, cid: int, **kwargs):
                return FakeBackfillIterator(messages=[])

            async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                if ids is not None:
                    return await super().get_messages(cid, ids=ids, **kwargs)
                return []

        service1 = TelegramArchiveService(
            self.config,
            self.store,
            media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
        )
        store2 = ArchiveStore(self.store.database_path)
        try:
            await service1.activate(IdleCrossInstanceClient(msg))
            # Let worker1 enter its idle wait loop with an empty queue.
            await asyncio.sleep(0.12)

            service2 = TelegramArchiveService(
                self.config,
                store2,
                media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
            )
            self.assertTrue(await service2._store_message(msg, event_type="new"))

            deadline = asyncio.get_running_loop().time() + 2.0
            while asyncio.get_running_loop().time() < deadline:
                if self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=382):
                    break
                await asyncio.sleep(0.03)

            files = self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=382)
            self.assertEqual(len(files), 1)
            self.assertTrue(Path(files[0]["file_path"]).exists())
            job = next(
                j for j in self.store.list_media_download_jobs(account_id="main")
                if j["chat_id"] == chat_id and j["message_id"] == 382
            )
            self.assertEqual(job["status"], "completed")
        finally:
            await service1.stop()
            store2.close()
