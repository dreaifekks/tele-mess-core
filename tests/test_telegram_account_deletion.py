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


class TelegramAccountDeletionTest(_TelegramIngestTestBase):
    async def test_delete_management_account_preserves_uncleaned_pending_path_for_later_cleanup(self) -> None:
        from unittest import mock

        chat_id = -1090
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        service = TelegramArchiveService(
            self.config,
            self.store,
            media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
        )

        class ReplacementMessage(FakeMessage):
            def __init__(self, payload: bytes, edit_date: datetime | None = None) -> None:
                super().__init__(383, chat_id, media=MessageMediaDocument())
                self._payload = payload
                self.edit_date = edit_date

            async def download_media(self, file: str) -> str:
                path = Path(file) / "clip.bin"
                path.write_bytes(self._payload)
                return str(path)

        msg_v1 = ReplacementMessage(b"old-clip")
        service.client = FakeMediaClient(msg_v1)
        self.assertTrue(await service._store_message(msg_v1, event_type="new"))
        await service.process_pending_media_downloads()
        v1_path = Path(self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=383)[0]["file_path"])
        self.assertTrue(v1_path.exists())

        msg_v2 = ReplacementMessage(b"new-clip", edit_date=datetime(2026, 3, 3, 12, 0, tzinfo=timezone.utc))
        service.client = FakeMediaClient(msg_v2)
        self.assertTrue(await service._store_message(msg_v2, event_type="edit"))

        orig_unlink = Path.unlink
        orig_stat = Path.stat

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
            # Deleting the management account while v1_path cannot be unlinked must preserve the pending cleanup record.
            self.store.delete_management_account(SOURCE_TELEGRAM, "main")

        self.assertTrue(v1_path.exists())
        self.assertEqual(self.store.state()["media_download_pending"], 0)
        self.assertEqual(self.store.state()["media_download_failed"], 0)
        preserved = self.store.list_media_jobs_with_pending_paths(account_id="alt", source=SOURCE_TELEGRAM)
        self.assertEqual(len(preserved), 1)
        self.assertEqual(preserved[0]["pending_file_path"], str(v1_path))
        self.assertEqual(preserved[0]["error_code"], "account_deleted")

        # Once permissions recover, another surviving account's orphan scan cleans v1_path and removes the tombstone row.
        alt_config = TelegramAccountConfig(
            account_id="alt",
            api_id=self.config.api_id,
            api_hash=self.config.api_hash,
            session_name="alt",
            session_dir=self.config.session_dir,
        )
        alt_service = TelegramArchiveService(alt_config, self.store)
        self.assertFalse(alt_service._cleanup_orphan_media_artifacts())
        self.assertFalse(v1_path.exists())
        self.assertFalse(v1_path.parent.exists())
        self.assertEqual(self.store.list_media_download_jobs(account_id="main"), [])

    async def test_cleanup_fences_stale_claim_atomically_and_never_deletes_renewed_staging_dir(self) -> None:
        chat_id = -1091
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        service = TelegramArchiveService(
            self.config,
            self.store,
            media_download=MediaDownloadConfig(max_attempts=1, retry_delay_seconds=0.05, stale_seconds=60.0),
        )
        msg = FakeMessage(390, chat_id, media=MessageMediaDocument())
        self.assertTrue(await service._store_message(msg, event_type="new"))
        claimed = self.store.claim_media_download_job("main", stale_seconds=60.0)
        assert claimed is not None
        job_id = claimed["job_id"]
        target_dir = self.store.database_path.parent / "media" / "main" / str(chat_id)
        staging_dir = target_dir / f".part-{job_id}-t1"
        staging_dir.mkdir(parents=True, exist_ok=True)
        staged_file = staging_dir / "390.bin"
        staged_file.write_bytes(b"in-progress")

        store2 = ArchiveStore(self.store.database_path)
        try:
            # Make lease briefly stale, then renew via heartbeat before connection 2 fences it.
            self.store._conn.execute(
                "UPDATE media_download_jobs SET updated_at = '2020-01-01T00:00:00+00:00' WHERE job_id = ?",
                (job_id,),
            )
            self.store._conn.commit()
            self.assertTrue(self.store.heartbeat_media_download_job(job_id, expected_claim_token=1))
            self.assertFalse(
                store2.cleanup_orphan_media_staging_dirs(
                    account_id="main",
                    source=SOURCE_TELEGRAM,
                    stale_seconds=60.0,
                )
            )
            self.assertTrue(staged_file.exists())

            # When lease is genuinely stale and cleanup wins the write lock, it fences claim_token BEFORE rmtree.
            self.store._conn.execute(
                "UPDATE media_download_jobs SET updated_at = '2020-01-01T00:00:00+00:00' WHERE job_id = ?",
                (job_id,),
            )
            self.store._conn.commit()
            self.assertFalse(
                store2.cleanup_orphan_media_staging_dirs(
                    account_id="main",
                    source=SOURCE_TELEGRAM,
                    stale_seconds=60.0,
                )
            )
            self.assertFalse(staging_dir.exists())
            self.assertFalse(self.store.heartbeat_media_download_job(job_id, expected_claim_token=1))
            fenced_job = self.store.get_media_download_job(job_id)
            assert fenced_job is not None
            self.assertEqual(fenced_job["status"], "failed")
            self.assertGreater(fenced_job["claim_token"], 1)
        finally:
            store2.close()

    async def test_idle_worker_decouples_sqlite_polling_from_filesystem_staging_scan(self) -> None:
        from unittest import mock

        chat_id = -1092
        target_dir = self.store.database_path.parent / "media" / "main" / str(chat_id)
        target_dir.mkdir(parents=True, exist_ok=True)
        for idx in range(100):
            (target_dir / f"mdj_existing{idx:04d}-t1").mkdir(exist_ok=True)

        class IdleClient(FakeMediaClient):
            def on(self, event_builder: object):
                return lambda fn: fn

            async def is_user_authorized(self) -> bool:
                return True

            def is_connected(self) -> bool:
                return True

            def iter_messages(self, cid: int, **kwargs):
                return FakeBackfillIterator(messages=[])

            async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                return []

        service = TelegramArchiveService(
            self.config,
            self.store,
            media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
        )
        fs_calls = {"count": 0}
        claim_calls = {"count": 0}
        orig_fs = self.store.cleanup_orphan_media_staging_dirs
        orig_claim = self.store.claim_media_download_job

        def count_fs(*args, **kwargs):
            fs_calls["count"] += 1
            return orig_fs(*args, **kwargs)

        def count_claim(*args, **kwargs):
            claim_calls["count"] += 1
            return orig_claim(*args, **kwargs)

        try:
            with (
                mock.patch.object(self.store, "cleanup_orphan_media_staging_dirs", side_effect=count_fs),
                mock.patch.object(self.store, "claim_media_download_job", side_effect=count_claim),
            ):
                await service.activate(IdleClient())
                await asyncio.sleep(0.45)
        finally:
            await service.stop()

        self.assertGreaterEqual(claim_calls["count"], 4)
        self.assertEqual(fs_calls["count"], 1)

    async def test_deleting_last_account_cleans_up_crashed_part_dir_and_pending_path_via_runtime_manager(self) -> None:
        import shutil
        from unittest import mock

        from tele_mess_core.config import (
            AppConfig,
            LoggingConfig,
            ServerConfig,
            StorageConfig,
            TelegramConfig,
        )
        from tele_mess_core.models import AccountRecord
        from tele_mess_core.server.api import _delete_management_account
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        chat_id = -1093
        self.store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "main", "Main Account", "user"))
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        app_config = AppConfig(
            storage=StorageConfig(database=self.store.database_path),
            server=ServerConfig(),
            logging=LoggingConfig(),
            telegram=TelegramConfig(
                accounts=[self.config],
                media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
            ),
        )

        # Create both a crashed .part-* staging dir AND a superseded pending_file_path under main.
        service = TelegramArchiveService(
            self.config,
            self.store,
            media_download=app_config.telegram.media_download,
        )

        class ReplaceMsg(FakeMessage):
            def __init__(self, payload: bytes, edit_date: datetime | None = None) -> None:
                super().__init__(391, chat_id, media=MessageMediaDocument())
                self._payload = payload
                self.edit_date = edit_date

            async def download_media(self, file: str) -> str:
                path = Path(file) / "doc.bin"
                path.write_bytes(self._payload)
                return str(path)

        msg_v1 = ReplaceMsg(b"old-doc")
        service.client = FakeMediaClient(msg_v1)
        self.assertTrue(await service._store_message(msg_v1, event_type="new"))
        await service.process_pending_media_downloads()
        v1_path = Path(self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=391)[0]["file_path"])

        msg_v2 = ReplaceMsg(b"new-doc", edit_date=datetime(2026, 3, 4, 12, 0, tzinfo=timezone.utc))
        service.client = FakeMediaClient(msg_v2)
        self.assertTrue(await service._store_message(msg_v2, event_type="edit"))

        crashed_part_dir = self.store.database_path.parent / "media" / "main" / str(chat_id) / ".part-mdj_crashed0001-t1"
        crashed_part_dir.mkdir(parents=True, exist_ok=True)
        (crashed_part_dir / "partial.bin").write_bytes(b"partial-crash")

        class MinimalRuntimeClient:
            def __init__(self) -> None:
                self._connected = True

            async def connect(self) -> None:
                self._connected = True

            async def disconnect(self) -> None:
                self._connected = False

            def is_connected(self) -> bool:
                return self._connected

            async def is_user_authorized(self) -> bool:
                return False

            def on(self, event_builder: object):
                return lambda fn: fn

        manager = TelegramRuntimeManager(
            app_config,
            self.store,
            client_factory=lambda _cfg: MinimalRuntimeClient(),
            ingest=False,
        )
        orig_unlink = Path.unlink
        orig_stat = Path.stat
        orig_rmtree = shutil.rmtree
        block_cleanup = {"enabled": True}

        def guarded_unlink(path_self: Path, *args, **kwargs):
            if block_cleanup["enabled"] and path_self == v1_path:
                raise PermissionError(errno.EACCES, "Permission denied", str(path_self))
            return orig_unlink(path_self, *args, **kwargs)

        def guarded_stat(path_self: Path, *args, **kwargs):
            if block_cleanup["enabled"] and path_self == v1_path:
                raise PermissionError(errno.EACCES, "Permission denied", str(path_self))
            return orig_stat(path_self, *args, **kwargs)

        def guarded_rmtree(path_arg, *args, **kwargs):
            if block_cleanup["enabled"] and Path(path_arg) == crashed_part_dir:
                raise PermissionError(errno.EACCES, "Permission denied", str(path_arg))
            return orig_rmtree(path_arg, *args, **kwargs)

        await manager.start()
        try:
            with (
                mock.patch.object(Path, "unlink", guarded_unlink),
                mock.patch.object(Path, "stat", guarded_stat),
                mock.patch("tele_mess_core.archive.store.shutil.rmtree", side_effect=guarded_rmtree),
            ):
                await service.process_pending_media_downloads(max_jobs=1)
                # Delete the ONLY account through the management API helper (from a worker thread, like HTTP does).
                await asyncio.to_thread(
                    _delete_management_account,
                    self.store,
                    {"source": SOURCE_TELEGRAM, "account_id": "main"},
                    manager,
                )
                self.assertEqual(manager.statuses(), [])
                self.assertTrue(os.path.exists(v1_path))
                self.assertTrue(os.path.exists(crashed_part_dir))

                # Release EACCES: manager's account-independent cleanup task must clean BOTH artifacts with 0 accounts!
                block_cleanup["enabled"] = False
                deadline = asyncio.get_running_loop().time() + 3.0
                while asyncio.get_running_loop().time() < deadline:
                    if not v1_path.exists() and not crashed_part_dir.exists():
                        break
                    await asyncio.sleep(0.03)

            self.assertFalse(v1_path.exists())
            self.assertFalse(v1_path.parent.exists())
            self.assertFalse(crashed_part_dir.exists())
            self.assertEqual(self.store.list_media_download_jobs(account_id="main"), [])
        finally:
            await manager.stop()

    async def test_deleting_other_source_same_account_id_and_post_delete_claim_do_not_harm_live_telegram_download(
        self,
    ) -> None:
        from tele_mess_core.models import AccountRecord
        from tele_mess_core.server.api import _delete_management_account

        chat_id = -1094
        self.store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "main", "TG Main", "user"))
        self.store.upsert_account(AccountRecord("other_source", "main", "Other Main", "user"))
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        service = TelegramArchiveService(
            self.config,
            self.store,
            media_download=MediaDownloadConfig(max_attempts=1, retry_delay_seconds=0.05, stale_seconds=60.0),
        )
        msg = FakeMessage(392, chat_id, media=MessageMediaDocument())
        self.assertTrue(await service._store_message(msg, event_type="new"))
        claimed = self.store.claim_media_download_job("main", stale_seconds=60.0)
        assert claimed is not None
        job_id = claimed["job_id"]
        target_dir = self.store.database_path.parent / "media" / "main" / str(chat_id)
        staging_dir = target_dir / f".part-{job_id}-t1"
        staging_dir.mkdir(parents=True, exist_ok=True)
        staged_file = staging_dir / "active.bin"
        staged_file.write_bytes(b"live-telegram-bytes")

        # Deleting other_source:main must NEVER fence or delete telegram:main's active download or staging dir.
        _delete_management_account(self.store, {"source": "other_source", "account_id": "main"}, None)
        job_after = self.store.get_media_download_job(job_id)
        assert job_after is not None
        self.assertEqual(job_after["status"], "downloading")
        self.assertEqual(job_after["claim_token"], 1)
        self.assertTrue(staged_file.exists())
        self.assertTrue(self.store.heartbeat_media_download_job(job_id, expected_claim_token=1))

        # Post-delete staging cleanup (allow_fencing_downloading=False) also protects any newly created claim.
        self.assertFalse(
            self.store.cleanup_orphan_media_staging_dirs(
                account_id="main",
                source=SOURCE_TELEGRAM,
                stale_seconds=0.0,
                include_deleted_accounts=False,
                allow_fencing_downloading=False,
            )
        )
        self.assertTrue(staged_file.exists())
        job_still_live = self.store.get_media_download_job(job_id)
        assert job_still_live is not None
        self.assertEqual(job_still_live["status"], "downloading")

    async def test_manager_stop_waits_for_inflight_cleanup_thread_before_returning(self) -> None:
        import threading
        from unittest import mock

        from tele_mess_core.config import (
            AppConfig,
            LoggingConfig,
            ServerConfig,
            StorageConfig,
            TelegramConfig,
        )
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "manager_stop_cleanup.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            app_config = AppConfig(
                storage=StorageConfig(database=db_path),
                server=ServerConfig(),
                logging=LoggingConfig(),
                telegram=TelegramConfig(
                    accounts=[],
                    media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
                ),
            )
            entered = threading.Event()
            release = threading.Event()
            thread_errors: list[BaseException] = []

            def blocking_cleanup(*args, **kwargs) -> bool:
                entered.set()
                release.wait(timeout=5.0)
                try:
                    # Access SQLite after being released to prove store is still open until stop() completes.
                    local_store.state()
                except BaseException as exc:
                    thread_errors.append(exc)
                    raise
                return False

            manager = TelegramRuntimeManager(
                app_config,
                local_store,
                client_factory=lambda _cfg: None,
                ingest=False,
            )
            with mock.patch.object(
                local_store,
                "cleanup_deleted_account_media_artifacts",
                side_effect=blocking_cleanup,
            ):
                await manager.start()
                self.assertTrue(await asyncio.to_thread(entered.wait, 2.0))
                stop_task = asyncio.create_task(manager.stop())
                await asyncio.sleep(0.05)
                self.assertFalse(stop_task.done())
                release.set()
                await asyncio.wait_for(stop_task, timeout=2.0)
            local_store.close()
            self.assertEqual(thread_errors, [])

    async def test_service_stop_waits_for_inflight_staging_scan_thread_before_returning(self) -> None:
        import threading
        from unittest import mock

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "service_stop_cleanup.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            service = TelegramArchiveService(
                self.config,
                local_store,
                media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
            )
            entered = threading.Event()
            release = threading.Event()
            thread_errors: list[BaseException] = []

            def blocking_fs_scan(*args, **kwargs) -> bool:
                entered.set()
                release.wait(timeout=5.0)
                try:
                    local_store.state()
                except BaseException as exc:
                    thread_errors.append(exc)
                    raise
                return False

            class IdleClient(FakeMediaClient):
                def on(self, event_builder: object):
                    return lambda fn: fn

                async def is_user_authorized(self) -> bool:
                    return True

                def is_connected(self) -> bool:
                    return True

                def iter_messages(self, cid: int, **kwargs):
                    return FakeBackfillIterator(messages=[])

                async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                    return []

            with mock.patch.object(
                local_store,
                "cleanup_orphan_media_staging_dirs",
                side_effect=blocking_fs_scan,
            ):
                await service.activate(IdleClient())
                self.assertTrue(await asyncio.to_thread(entered.wait, 2.0))
                stop_task = asyncio.create_task(service.stop())
                await asyncio.sleep(0.05)
                self.assertFalse(stop_task.done())
                release.set()
                await asyncio.wait_for(stop_task, timeout=2.0)
            local_store.close()
            self.assertEqual(thread_errors, [])

    async def test_cancelled_first_stop_still_blocks_second_stop_until_cleanup_threads_exit(self) -> None:
        import threading
        from unittest import mock

        from tele_mess_core.config import (
            AppConfig,
            LoggingConfig,
            ServerConfig,
            StorageConfig,
            TelegramConfig,
        )
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        # Part A: Manager stop() cancelled while deleted-account cleanup thread is paused;
        # second stop() MUST still wait for the thread to exit before returning.
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "manager_cancel_stop.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            app_config = AppConfig(
                storage=StorageConfig(database=db_path),
                server=ServerConfig(),
                logging=LoggingConfig(),
                telegram=TelegramConfig(
                    accounts=[],
                    media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
                ),
            )
            entered = threading.Event()
            release = threading.Event()
            thread_errors: list[BaseException] = []

            def blocking_cleanup(*args, **kwargs) -> bool:
                entered.set()
                release.wait(timeout=5.0)
                try:
                    local_store.state()
                except BaseException as exc:
                    thread_errors.append(exc)
                    raise
                return False

            manager = TelegramRuntimeManager(
                app_config,
                local_store,
                client_factory=lambda _cfg: None,
                ingest=False,
            )
            with mock.patch.object(
                local_store,
                "cleanup_deleted_account_media_artifacts",
                side_effect=blocking_cleanup,
            ):
                await manager.start()
                self.assertTrue(await asyncio.to_thread(entered.wait, 2.0))
                stop1 = asyncio.create_task(manager.stop())
                await asyncio.sleep(0.05)
                self.assertFalse(stop1.done())
                stop1.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await stop1

                stop2 = asyncio.create_task(manager.stop())
                await asyncio.sleep(0.05)
                self.assertFalse(stop2.done())
                release.set()
                await asyncio.wait_for(stop2, timeout=2.0)
            local_store.close()
            self.assertEqual(thread_errors, [])

        # Part B: Service stop() cancelled while staging-scan thread is paused;
        # second stop() MUST still wait for the thread to exit before returning.
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "service_cancel_stop.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            service = TelegramArchiveService(
                self.config,
                local_store,
                media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
            )
            entered = threading.Event()
            release = threading.Event()
            thread_errors = []

            def blocking_fs_scan(*args, **kwargs) -> bool:
                entered.set()
                release.wait(timeout=5.0)
                try:
                    local_store.state()
                except BaseException as exc:
                    thread_errors.append(exc)
                    raise
                return False

            class IdleClient(FakeMediaClient):
                def on(self, event_builder: object):
                    return lambda fn: fn

                async def is_user_authorized(self) -> bool:
                    return True

                def is_connected(self) -> bool:
                    return True

                def iter_messages(self, cid: int, **kwargs):
                    return FakeBackfillIterator(messages=[])

                async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                    return []

            with mock.patch.object(
                local_store,
                "cleanup_orphan_media_staging_dirs",
                side_effect=blocking_fs_scan,
            ):
                await service.activate(IdleClient())
                self.assertTrue(await asyncio.to_thread(entered.wait, 2.0))
                stop1 = asyncio.create_task(service.stop())
                await asyncio.sleep(0.05)
                self.assertFalse(stop1.done())
                stop1.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await stop1

                stop2 = asyncio.create_task(service.stop())
                await asyncio.sleep(0.05)
                self.assertFalse(stop2.done())
                release.set()
                await asyncio.wait_for(stop2, timeout=2.0)
            local_store.close()
            self.assertEqual(thread_errors, [])

    async def test_delete_management_account_retry_after_unregister_timeout_waits_for_old_runtime_to_stop(
        self,
    ) -> None:
        import threading
        from unittest import mock

        from tele_mess_core.config import (
            AppConfig,
            LoggingConfig,
            ServerConfig,
            StorageConfig,
            TelegramConfig,
        )
        from tele_mess_core.models import AccountRecord
        from tele_mess_core.server.api import _delete_management_account
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "unregister_retry.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            local_store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "main", "Main", "user"))
            app_config = AppConfig(
                storage=StorageConfig(database=db_path),
                server=ServerConfig(),
                logging=LoggingConfig(),
                telegram=TelegramConfig(
                    accounts=[self.config],
                    media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
                ),
            )
            entered = threading.Event()
            release = threading.Event()
            thread_exited = threading.Event()

            class AuthorizedFakeClient:
                def __init__(self) -> None:
                    self._connected = False
                    self.disconnected = False

                async def connect(self) -> None:
                    self._connected = True

                async def disconnect(self) -> None:
                    self._connected = False
                    self.disconnected = True

                def is_connected(self) -> bool:
                    return self._connected

                async def is_user_authorized(self) -> bool:
                    return True

                async def get_me(self):
                    return SimpleNamespace(id=1, first_name="Main", last_name=None, username="main")

                def on(self, event_builder: object):
                    return lambda fn: fn

                def iter_messages(self, cid: int, **kwargs):
                    return FakeBackfillIterator(messages=[])

                async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                    return []

            client = AuthorizedFakeClient()
            manager = TelegramRuntimeManager(
                app_config,
                local_store,
                client_factory=lambda _cfg: client,
                call_timeout=0.12,
                ingest=True,
            )

            def blocking_fs_scan(*args, **kwargs) -> bool:
                if kwargs.get("deleted_accounts_only"):
                    return False
                entered.set()
                release.wait(timeout=5.0)
                thread_exited.set()
                return False

            with mock.patch.object(
                local_store,
                "cleanup_orphan_media_staging_dirs",
                side_effect=blocking_fs_scan,
            ):
                await manager.start()
                try:
                    self.assertTrue(await asyncio.to_thread(entered.wait, 2.0))
                    # First delete call times out while unregister_account waits for the paused cleanup thread.
                    with self.assertRaises(TimeoutError):
                        await asyncio.to_thread(
                            _delete_management_account,
                            local_store,
                            {"source": SOURCE_TELEGRAM, "account_id": "main"},
                            manager,
                        )
                    self.assertIsNotNone(local_store.get_management_account(SOURCE_TELEGRAM, "main"))
                    self.assertFalse(client.disconnected)
                    self.assertFalse(thread_exited.is_set())

                    # Retry delete with a normal timeout: MUST block until the old runtime finishes stopping.
                    manager.call_timeout = 5.0
                    retry_task = asyncio.create_task(
                        asyncio.to_thread(
                            _delete_management_account,
                            local_store,
                            {"source": SOURCE_TELEGRAM, "account_id": "main"},
                            manager,
                        )
                    )
                    await asyncio.sleep(0.08)
                    self.assertFalse(retry_task.done())
                    self.assertIsNotNone(local_store.get_management_account(SOURCE_TELEGRAM, "main"))
                    self.assertFalse(client.disconnected)

                    # Release the paused cleanup thread; old runtime stops cleanly and retry commits deletion.
                    release.set()
                    result = await asyncio.wait_for(retry_task, timeout=3.0)
                    self.assertEqual(result["account_id"], "main")
                    self.assertTrue(thread_exited.is_set())
                    self.assertTrue(client.disconnected)
                    self.assertIsNone(local_store.get_management_account(SOURCE_TELEGRAM, "main"))
                finally:
                    release.set()
                    await manager.stop()
            local_store.close()

    async def test_concurrent_create_and_delete_management_account_stay_consistent(self) -> None:
        import threading
        from unittest import mock

        from tele_mess_core.config import (
            AppConfig,
            LoggingConfig,
            ServerConfig,
            StorageConfig,
            TelegramConfig,
        )
        from tele_mess_core.models import AccountRecord
        from tele_mess_core.server.api import _create_management_account, _delete_management_account
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "concurrent_create_delete.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            local_store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "main", "Main", "user"))
            app_config = AppConfig(
                storage=StorageConfig(database=db_path),
                server=ServerConfig(),
                logging=LoggingConfig(),
                telegram=TelegramConfig(
                    accounts=[self.config],
                    media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
                ),
            )
            entered = threading.Event()
            release = threading.Event()
            block_first_scan = {"active": True}

            class MinimalAuthClient:
                def __init__(self) -> None:
                    self._connected = False

                async def connect(self) -> None:
                    self._connected = True

                async def disconnect(self) -> None:
                    self._connected = False

                def is_connected(self) -> bool:
                    return self._connected

                async def is_user_authorized(self) -> bool:
                    return True

                async def get_me(self):
                    return SimpleNamespace(id=1, first_name="Main", last_name=None, username="main")

                def on(self, event_builder: object):
                    return lambda fn: fn

                def iter_messages(self, cid: int, **kwargs):
                    return FakeBackfillIterator(messages=[])

                async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                    return []

            def blocking_first_scan(*args, **kwargs) -> bool:
                if kwargs.get("deleted_accounts_only"):
                    return False
                if block_first_scan["active"]:
                    block_first_scan["active"] = False
                    entered.set()
                    release.wait(timeout=5.0)
                return False

            manager = TelegramRuntimeManager(
                app_config,
                local_store,
                client_factory=lambda _cfg: MinimalAuthClient(),
                ingest=True,
            )
            with mock.patch.object(
                local_store,
                "cleanup_orphan_media_staging_dirs",
                side_effect=blocking_first_scan,
            ):
                await manager.start()
                try:
                    self.assertTrue(await asyncio.to_thread(entered.wait, 2.0))
                    # Begin stopping old runtime via unregister, then run concurrent POST and DELETE for "main".
                    delete_task = asyncio.create_task(
                        asyncio.to_thread(
                            _delete_management_account,
                            local_store,
                            {"source": SOURCE_TELEGRAM, "account_id": "main"},
                            manager,
                        )
                    )
                    await asyncio.sleep(0.05)
                    create_task = asyncio.create_task(
                        asyncio.to_thread(
                            _create_management_account,
                            app_config,
                            local_store,
                            {
                                "source": SOURCE_TELEGRAM,
                                "account_id": "main",
                                "display_name": "Main Recreated",
                                "session_dir": str(self.config.session_dir),
                            },
                            manager,
                        )
                    )
                    await asyncio.sleep(0.05)
                    # Because mutations are serialized per (source, account_id), create cannot interleave mid-delete.
                    self.assertFalse(delete_task.done())
                    self.assertFalse(create_task.done())
                    release.set()
                    await asyncio.gather(delete_task, create_task)
                    db_exists = local_store.get_management_account(SOURCE_TELEGRAM, "main") is not None
                    runtime_exists = "main" in {s["account_id"] for s in manager.statuses()}
                    self.assertEqual(db_exists, runtime_exists)
                    self.assertTrue(db_exists)

                    # Also verify POST followed concurrently by DELETE leaves neither DB record nor running runtime.
                    c2 = asyncio.create_task(
                        asyncio.to_thread(
                            _create_management_account,
                            app_config,
                            local_store,
                            {
                                "source": SOURCE_TELEGRAM,
                                "account_id": "main",
                                "display_name": "Main Updated",
                                "session_dir": str(self.config.session_dir),
                            },
                            manager,
                        )
                    )
                    d2 = asyncio.create_task(
                        asyncio.to_thread(
                            _delete_management_account,
                            local_store,
                            {"source": SOURCE_TELEGRAM, "account_id": "main"},
                            manager,
                        )
                    )
                    await asyncio.gather(c2, d2)
                    db_exists_2 = local_store.get_management_account(SOURCE_TELEGRAM, "main") is not None
                    runtime_exists_2 = "main" in {s["account_id"] for s in manager.statuses()}
                    self.assertEqual(db_exists_2, runtime_exists_2)
                finally:
                    release.set()
                    await manager.stop()
            local_store.close()

    async def test_global_stop_rejects_concurrent_registration_and_waits_for_all_runtimes(self) -> None:
        import threading
        from unittest import mock

        from tele_mess_core.config import (
            AppConfig,
            LoggingConfig,
            ServerConfig,
            StorageConfig,
            TelegramConfig,
        )
        from tele_mess_core.models import AccountRecord
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "stop_rejects_register.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            local_store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "main", "Main", "user"))
            app_config = AppConfig(
                storage=StorageConfig(database=db_path),
                server=ServerConfig(),
                logging=LoggingConfig(),
                telegram=TelegramConfig(
                    accounts=[self.config],
                    media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
                ),
            )
            entered = threading.Event()
            release = threading.Event()
            created_clients: list[object] = []

            class TrackedClient:
                def __init__(self) -> None:
                    self._connected = False
                    created_clients.append(self)

                async def connect(self) -> None:
                    self._connected = True

                async def disconnect(self) -> None:
                    self._connected = False

                def is_connected(self) -> bool:
                    return self._connected

                async def is_user_authorized(self) -> bool:
                    return True

                async def get_me(self):
                    return SimpleNamespace(id=1, first_name="Main", last_name=None, username="main")

                def on(self, event_builder: object):
                    return lambda fn: fn

                def iter_messages(self, cid: int, **kwargs):
                    return FakeBackfillIterator(messages=[])

                async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                    return []

            def blocking_fs_scan(*args, **kwargs) -> bool:
                if kwargs.get("deleted_accounts_only"):
                    return False
                entered.set()
                release.wait(timeout=5.0)
                return False

            manager = TelegramRuntimeManager(
                app_config,
                local_store,
                client_factory=lambda _cfg: TrackedClient(),
                ingest=True,
            )
            with mock.patch.object(
                local_store,
                "cleanup_orphan_media_staging_dirs",
                side_effect=blocking_fs_scan,
            ):
                await manager.start()
                self.assertTrue(await asyncio.to_thread(entered.wait, 2.0))
                # Start unregistering old runtime so a concurrent _register_account suspends awaiting its stop task.
                unreg_task = asyncio.create_task(manager._unregister_account("main"))
                await asyncio.sleep(0.03)
                suspended_reg = asyncio.create_task(manager._register_account(self.config))
                await asyncio.sleep(0.03)
                self.assertFalse(suspended_reg.done())

                # Now start global stop() while old runtime is still stopping and suspended_reg is waiting.
                stop_task = asyncio.create_task(manager.stop())
                await asyncio.sleep(0.03)
                # Direct registration during global stop is rejected immediately.
                with self.assertRaises(RuntimeError):
                    await asyncio.to_thread(manager.register_account, self.config)

                release.set()
                await asyncio.wait_for(stop_task, timeout=3.0)
                await asyncio.gather(unreg_task, return_exceptions=True)
                with self.assertRaises(RuntimeError):
                    await suspended_reg

            self.assertEqual(len(created_clients), 1)
            self.assertEqual(manager.statuses(), [])
            self.assertEqual(manager._runtimes, {})
            self.assertEqual(manager._stopping_runtimes, {})
            local_store.close()

    async def test_auth_status_concurrent_with_account_delete_does_not_restart_deleted_sqlite_account(
        self,
    ) -> None:
        import threading
        from unittest import mock

        from tele_mess_core.config import (
            AppConfig,
            LoggingConfig,
            ServerConfig,
            StorageConfig,
            TelegramConfig,
        )
        from tele_mess_core.models import AccountAuthRecord, AccountRecord
        from tele_mess_core.server.api import _auth_status, _delete_management_account
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "auth_status_vs_delete.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            # "dyn" exists ONLY in SQLite (not in static config.telegram.accounts).
            local_store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "dyn", "Dynamic", "telegram"))
            local_store.upsert_account_auth(
                AccountAuthRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="dyn",
                    auth_state="authorized",
                    session_name="dyn",
                    session_dir=str(self.config.session_dir),
                )
            )
            app_config = AppConfig(
                storage=StorageConfig(database=db_path),
                server=ServerConfig(),
                logging=LoggingConfig(),
                telegram=TelegramConfig(
                    accounts=[self.config],
                    media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
                ),
            )
            entered = threading.Event()
            release = threading.Event()
            dyn_clients_created: list[object] = []

            class DynClient:
                def __init__(self, account_id: str) -> None:
                    self.account_id = account_id
                    self._connected = False
                    if account_id == "dyn":
                        dyn_clients_created.append(self)

                async def connect(self) -> None:
                    self._connected = True

                async def disconnect(self) -> None:
                    self._connected = False

                def is_connected(self) -> bool:
                    return self._connected

                async def is_user_authorized(self) -> bool:
                    return True

                async def get_me(self):
                    return SimpleNamespace(id=99, first_name=self.account_id, last_name=None, username=self.account_id)

                def on(self, event_builder: object):
                    return lambda fn: fn

                def iter_messages(self, cid: int, **kwargs):
                    return FakeBackfillIterator(messages=[])

                async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                    return []

            def blocking_dyn_scan(*args, **kwargs) -> bool:
                if kwargs.get("account_id") == "dyn" and not kwargs.get("deleted_accounts_only"):
                    entered.set()
                    release.wait(timeout=5.0)
                return False

            manager = TelegramRuntimeManager(
                app_config,
                local_store,
                client_factory=lambda cfg: DynClient(cfg.account_id),
                ingest=True,
            )
            with mock.patch.object(
                local_store,
                "cleanup_orphan_media_staging_dirs",
                side_effect=blocking_dyn_scan,
            ):
                await manager.start()
                try:
                    self.assertTrue(await asyncio.to_thread(entered.wait, 2.0))
                    delete_task = asyncio.create_task(
                        asyncio.to_thread(
                            _delete_management_account,
                            local_store,
                            {"source": SOURCE_TELEGRAM, "account_id": "dyn"},
                            manager,
                        )
                    )
                    await asyncio.sleep(0.05)
                    auth_task = asyncio.create_task(
                        asyncio.to_thread(
                            _auth_status,
                            {"source": SOURCE_TELEGRAM, "account_id": "dyn"},
                            manager,
                        )
                    )
                    await asyncio.sleep(0.05)
                    self.assertFalse(delete_task.done())
                    self.assertFalse(auth_task.done())

                    release.set()
                    await asyncio.wait_for(delete_task, timeout=3.0)
                    with self.assertRaises(ValueError):
                        await asyncio.wait_for(auth_task, timeout=3.0)

                    self.assertEqual(len(dyn_clients_created), 1)
                    self.assertNotIn("dyn", {s["account_id"] for s in manager.statuses()})
                    self.assertIsNone(local_store.get_management_account(SOURCE_TELEGRAM, "dyn"))
                    auth_rows = local_store._conn.execute(
                        "SELECT * FROM account_auth WHERE source = ? AND account_id = ?",
                        (SOURCE_TELEGRAM, "dyn"),
                    ).fetchall()
                    self.assertEqual(auth_rows, [])
                finally:
                    release.set()
                    await manager.stop()
            local_store.close()

    async def test_delayed_auth_status_write_after_delete_cannot_resurrect_deleted_account(self) -> None:
        import threading
        from unittest import mock

        from tele_mess_core.config import (
            AppConfig,
            LoggingConfig,
            ServerConfig,
            StorageConfig,
            TelegramConfig,
        )
        from tele_mess_core.models import AccountAuthRecord, AccountRecord
        from tele_mess_core.server.api import _auth_status, _create_management_account, _delete_management_account
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "delayed_auth_write_vs_delete.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            local_store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "dyn", "Dynamic", "telegram"))
            local_store.upsert_account_auth(
                AccountAuthRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="dyn",
                    auth_state="authorized",
                    session_name="dyn",
                    session_dir=str(self.config.session_dir),
                )
            )
            app_config = AppConfig(
                storage=StorageConfig(database=db_path),
                server=ServerConfig(),
                logging=LoggingConfig(),
                telegram=TelegramConfig(
                    accounts=[self.config],
                    media_download=MediaDownloadConfig(max_attempts=3, retry_delay_seconds=0.05, stale_seconds=60.0),
                ),
            )
            entered_write = threading.Event()
            release_write = threading.Event()
            write_finished = threading.Event()
            paused_once = {"done": False}
            orig_upsert_auth = local_store.upsert_account_auth
            write_results: list[bool] = []

            def delayed_upsert_auth(auth, *args, **kwargs):
                if auth.account_id == "dyn" and kwargs.get("owner_id") and not paused_once["done"]:
                    paused_once["done"] = True
                    entered_write.set()
                    release_write.wait(timeout=5.0)
                    wrote = orig_upsert_auth(auth, *args, **kwargs)
                    write_results.append(wrote)
                    write_finished.set()
                    return wrote
                return orig_upsert_auth(auth, *args, **kwargs)

            class AuthOnlyClient:
                def __init__(self) -> None:
                    self._connected = False

                async def connect(self) -> None:
                    self._connected = True

                async def disconnect(self) -> None:
                    self._connected = False

                def is_connected(self) -> bool:
                    return self._connected

                async def is_user_authorized(self) -> bool:
                    return True

                async def get_me(self):
                    return SimpleNamespace(id=77, first_name="Dyn", last_name=None, username="dyn", phone="+10000")

                def on(self, event_builder: object):
                    return lambda fn: fn

            manager = TelegramRuntimeManager(
                app_config,
                local_store,
                client_factory=lambda _cfg: AuthOnlyClient(),
                ingest=False,
                management_timeout_seconds=0.15,
            )
            with mock.patch.object(local_store, "upsert_account_auth", side_effect=delayed_upsert_auth):
                await manager.start()
                try:
                    # Start auth/status so its store-write thread blocks right before upsert_account_auth.
                    auth_task = asyncio.create_task(
                        asyncio.to_thread(
                            _auth_status,
                            {"source": SOURCE_TELEGRAM, "account_id": "dyn"},
                            manager,
                        )
                    )
                    self.assertTrue(await asyncio.to_thread(entered_write.wait, 2.0))
                    # Delete "dyn" while the stale auth write thread is still delayed (even if stop() timed out join).
                    await asyncio.to_thread(
                        _delete_management_account,
                        local_store,
                        {"source": SOURCE_TELEGRAM, "account_id": "dyn"},
                        manager,
                    )
                    self.assertIsNone(local_store.get_management_account(SOURCE_TELEGRAM, "dyn"))

                    # Release the delayed write: SQLite MUST atomically reject both account_auth and accounts!
                    release_write.set()
                    self.assertTrue(await asyncio.to_thread(write_finished.wait, 2.0))
                    await asyncio.wait_for(auth_task, timeout=3.0)
                    self.assertEqual(write_results, [False])
                    self.assertIsNone(local_store.get_management_account(SOURCE_TELEGRAM, "dyn"))
                    acc_rows = local_store._conn.execute(
                        "SELECT * FROM accounts WHERE source = ? AND account_id = ?",
                        (SOURCE_TELEGRAM, "dyn"),
                    ).fetchall()
                    auth_rows = local_store._conn.execute(
                        "SELECT * FROM account_auth WHERE source = ? AND account_id = ?",
                        (SOURCE_TELEGRAM, "dyn"),
                    ).fetchall()
                    self.assertEqual(acc_rows, [])
                    self.assertEqual(auth_rows, [])

                    # Owner-only writes (without expected_seq) from an old runtime are also rejected while deleted.
                    self.assertFalse(
                        orig_upsert_auth(
                            AccountAuthRecord(
                                source=SOURCE_TELEGRAM,
                                account_id="dyn",
                                auth_state="pending_code",
                                session_name="dyn",
                                session_dir=str(self.config.session_dir),
                            ),
                            owner_id="old-owner",
                            owner_epoch=99,
                            account_record=AccountRecord(SOURCE_TELEGRAM, "dyn", "dyn", "telegram"),
                        )
                    )
                    self.assertIsNone(local_store.get_management_account(SOURCE_TELEGRAM, "dyn"))

                    # Explicit recreation clears the deletion tombstone and allows normal future runtime writes.
                    created = await asyncio.to_thread(
                        _create_management_account,
                        app_config,
                        local_store,
                        {
                            "source": SOURCE_TELEGRAM,
                            "account_id": "dyn",
                            "display_name": "Dynamic v2",
                            "session_dir": str(self.config.session_dir),
                        },
                        manager,
                    )
                    self.assertEqual(created["account_id"], "dyn")
                    self.assertTrue(
                        orig_upsert_auth(
                            AccountAuthRecord(
                                source=SOURCE_TELEGRAM,
                                account_id="dyn",
                                auth_state="authorized",
                                session_name="dyn",
                                session_dir=str(self.config.session_dir),
                            ),
                            owner_id="new-owner",
                            owner_epoch=1,
                            account_record=AccountRecord(SOURCE_TELEGRAM, "dyn", "Dynamic v2", "telegram"),
                        )
                    )
                finally:
                    release_write.set()
                    await manager.stop()
            local_store.close()
