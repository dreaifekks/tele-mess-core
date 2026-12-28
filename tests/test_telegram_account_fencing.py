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


class TelegramAccountFencingTest(_TelegramIngestTestBase):
    async def test_rejected_auth_status_write_does_not_schedule_ingestion_or_resurrect_deleted_account(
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
            db_path = Path(tmp) / "rejected_auth_no_ingest.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            local_store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "dyn", "Dynamic", "telegram"))
            local_store.upsert_account_auth(
                AccountAuthRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="dyn",
                    auth_state="needs_login",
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
            paused_once = {"done": False}
            orig_upsert_auth = local_store.upsert_account_auth

            def delayed_upsert_auth(auth, *args, **kwargs):
                if (
                    auth.account_id == "dyn"
                    and auth.auth_state == "authorized"
                    and kwargs.get("expected_seq") is not None
                    and not paused_once["done"]
                ):
                    paused_once["done"] = True
                    entered_write.set()
                    release_write.wait(timeout=5.0)
                return orig_upsert_auth(auth, *args, **kwargs)

            class FlippingAuthClient:
                def __init__(self) -> None:
                    self._connected = False
                    self.authorized = False

                async def connect(self) -> None:
                    self._connected = True

                async def disconnect(self) -> None:
                    self._connected = False

                def is_connected(self) -> bool:
                    return self._connected

                async def is_user_authorized(self) -> bool:
                    return self.authorized

                def on(self, event_builder: object):
                    return lambda fn: fn

                def iter_messages(self, cid: int, **kwargs):
                    return FakeBackfillIterator(messages=[])

                async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                    return []

            dyn_client = FlippingAuthClient()
            manager = TelegramRuntimeManager(
                app_config,
                local_store,
                client_factory=lambda cfg: dyn_client if cfg.account_id == "dyn" else FlippingAuthClient(),
                ingest=True,
                management_timeout_seconds=5.0,
            )
            with mock.patch.object(local_store, "upsert_account_auth", side_effect=delayed_upsert_auth):
                await manager.start()
                try:
                    # Wait for supervisor's initial unauthorized check to settle, then flip client to authorized.
                    await asyncio.sleep(0.08)
                    old_runtime = manager._runtimes["dyn"]
                    dyn_client.authorized = True
                    auth_task = asyncio.create_task(
                        asyncio.to_thread(
                            _auth_status,
                            {"source": SOURCE_TELEGRAM, "account_id": "dyn"},
                            manager,
                        )
                    )
                    self.assertTrue(await asyncio.to_thread(entered_write.wait, 2.0))
                    # Delete "dyn" while auth/status write is delayed; stop() finishes and DELETE commits.
                    await asyncio.to_thread(
                        _delete_management_account,
                        local_store,
                        {"source": SOURCE_TELEGRAM, "account_id": "dyn"},
                        manager,
                    )
                    self.assertIsNone(local_store.get_management_account(SOURCE_TELEGRAM, "dyn"))

                    # Release the delayed write: auth/status MUST return conflict (authorized=False)
                    # and old runtime MUST NOT schedule ingestion or resurrect "dyn".
                    release_write.set()
                    status_result = await asyncio.wait_for(auth_task, timeout=3.0)
                    self.assertFalse(status_result["authorized"])
                    self.assertEqual(status_result["auth_state"], "conflict")
                    self.assertEqual(status_result["error"]["code"], "auth_state_conflict")
                    await asyncio.sleep(0.08)
                    self.assertIsNone(old_runtime._ingest_task)
                    self.assertIsNone(local_store.get_management_account(SOURCE_TELEGRAM, "dyn"))

                    # Even if a stale TelegramArchiveService from the old runtime calls activate(),
                    # its generation/owner-fenced write is rejected and does NOT clear the deletion mark.
                    stale_service = TelegramArchiveService(
                        old_runtime.config,
                        local_store,
                        auth_owner_provider=old_runtime._next_auth_mutation_owner,
                        account_generation=old_runtime._account_generation,
                    )
                    await stale_service.activate(dyn_client)
                    self.assertIsNone(stale_service._media_worker_task)
                    self.assertIsNone(local_store.get_management_account(SOURCE_TELEGRAM, "dyn"))
                finally:
                    release_write.set()
                    await manager.stop()
            local_store.close()

    async def test_recreated_account_rejects_old_owner_only_and_old_generation_writes_preserving_new_session_name(
        self,
    ) -> None:
        from tele_mess_core.config import (
            AppConfig,
            LoggingConfig,
            ServerConfig,
            StorageConfig,
            TelegramConfig,
        )
        from tele_mess_core.models import AccountAuthRecord, AccountRecord
        from tele_mess_core.server.api import _create_management_account

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "recreate_rejects_old_owner.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            app_config = AppConfig(
                storage=StorageConfig(database=db_path),
                server=ServerConfig(),
                logging=LoggingConfig(),
                telegram=TelegramConfig(accounts=[self.config]),
            )
            try:
                _create_management_account(
                    app_config,
                    local_store,
                    {
                        "source": SOURCE_TELEGRAM,
                        "account_id": "dyn",
                        "session_name": "old",
                        "session_dir": str(self.config.session_dir),
                    },
                    None,
                )
                gen_before_delete = local_store.get_account_generation(SOURCE_TELEGRAM, "dyn")
                # Old owner writes once before deletion.
                self.assertTrue(
                    local_store.upsert_account_auth(
                        AccountAuthRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="dyn",
                            auth_state="code_sent",
                            session_name="old",
                            session_dir=str(self.config.session_dir),
                        ),
                        owner_id="old-owner",
                        owner_epoch=1,
                        expected_generation=gen_before_delete,
                    )
                )

                # Delete and explicitly recreate with session_name="new".
                local_store.delete_management_account(SOURCE_TELEGRAM, "dyn")
                _create_management_account(
                    app_config,
                    local_store,
                    {
                        "source": SOURCE_TELEGRAM,
                        "account_id": "dyn",
                        "session_name": "new",
                        "session_dir": str(self.config.session_dir),
                    },
                    None,
                )
                gen_after_recreate = local_store.get_account_generation(SOURCE_TELEGRAM, "dyn")
                self.assertGreater(gen_after_recreate, gen_before_delete)

                # Owner-only write (no expected_seq, no expected_generation) from revoked old-owner MUST be rejected.
                self.assertFalse(
                    local_store.upsert_account_auth(
                        AccountAuthRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="dyn",
                            auth_state="authorized",
                            session_name="old",
                            session_dir=str(self.config.session_dir),
                        ),
                        owner_id="old-owner",
                        owner_epoch=99,
                        account_record=AccountRecord(SOURCE_TELEGRAM, "dyn", "old", "telegram"),
                    )
                )
                # Old-generation write from a never-written pre-delete runtime MUST also be rejected.
                self.assertFalse(
                    local_store.upsert_account_auth(
                        AccountAuthRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="dyn",
                            auth_state="authorized",
                            session_name="old",
                            session_dir=str(self.config.session_dir),
                        ),
                        owner_id="old-owner-unwritten",
                        owner_epoch=1,
                        expected_generation=gen_before_delete,
                        account_record=AccountRecord(SOURCE_TELEGRAM, "dyn", "old", "telegram"),
                    )
                )
                acct = local_store.get_management_account(SOURCE_TELEGRAM, "dyn")
                assert acct is not None
                self.assertEqual(acct["session_name"], "new")

                # New runtime in the recreated generation writes cleanly.
                self.assertTrue(
                    local_store.upsert_account_auth(
                        AccountAuthRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="dyn",
                            auth_state="authorized",
                            session_name="new",
                            session_dir=str(self.config.session_dir),
                        ),
                        owner_id="new-owner",
                        owner_epoch=1,
                        expected_generation=gen_after_recreate,
                        account_record=AccountRecord(SOURCE_TELEGRAM, "dyn", "dyn", "telegram"),
                    )
                )
                acct_after = local_store.get_management_account(SOURCE_TELEGRAM, "dyn")
                assert acct_after is not None
                self.assertEqual(acct_after["session_name"], "new")
                self.assertEqual(acct_after["auth_state"], "authorized")
            finally:
                local_store.close()

    async def test_inflight_delivery_aborts_without_resurrecting_deleted_account_auth(self) -> None:
        from tele_mess_core.config import (
            AppConfig,
            DailyDeliveryConfig,
            LoggingConfig,
            ServerConfig,
            StorageConfig,
            TelegramConfig,
        )
        from tele_mess_core.models import AccountAuthRecord, AccountRecord
        from tele_mess_core.telegram.manager import TelegramRuntimeManager
        from tele_mess_core.telegram.runtime import TelegramOperationError

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "delivery_vs_delete.db"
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
                telegram=TelegramConfig(accounts=[self.config]),
            )
            entered_auth = asyncio.Event()
            release_auth = asyncio.Event()

            class PausingDeliveryClient:
                def __init__(self) -> None:
                    self._connected = False
                    self.send_count = 0
                    self.pause_next_auth = False

                async def connect(self) -> None:
                    self._connected = True

                async def disconnect(self) -> None:
                    self._connected = False

                def is_connected(self) -> bool:
                    return self._connected

                async def is_user_authorized(self) -> bool:
                    if self.pause_next_auth:
                        self.pause_next_auth = False
                        entered_auth.set()
                        await release_auth.wait()
                    return True

                async def get_entity(self, origin_id: int):
                    return SimpleNamespace(id=origin_id)

                async def send_message(self, entity, body: str, **kwargs):
                    self.send_count += 1
                    return SimpleNamespace(id=1)

                def on(self, event_builder: object):
                    return lambda fn: fn

            dyn_client = PausingDeliveryClient()
            manager = TelegramRuntimeManager(
                app_config,
                local_store,
                client_factory=lambda cfg: dyn_client if cfg.account_id == "dyn" else PausingDeliveryClient(),
                ingest=False,
            )
            await manager.start()
            try:
                await asyncio.sleep(0.05)
                dyn_client.pause_next_auth = True
                delivery_task = asyncio.create_task(
                    manager.execute(
                        "dyn",
                        "deliver_chunk",
                        delivery=DailyDeliveryConfig(origin_id=-1099),
                        content="daily summary",
                    )
                )
                await asyncio.wait_for(entered_auth.wait(), timeout=2.0)

                # Delete the account while delivery is paused in is_user_authorized().
                local_store.delete_management_account(SOURCE_TELEGRAM, "dyn")
                self.assertIsNone(local_store.get_management_account(SOURCE_TELEGRAM, "dyn"))

                release_auth.set()
                with self.assertRaises(TelegramOperationError) as ctx:
                    await asyncio.wait_for(delivery_task, timeout=2.0)
                self.assertEqual(ctx.exception.code, "auth_state_conflict")
                self.assertEqual(dyn_client.send_count, 0)
                self.assertIsNone(local_store.get_management_account(SOURCE_TELEGRAM, "dyn"))
                auth_rows = local_store._conn.execute(
                    "SELECT * FROM account_auth WHERE source = ? AND account_id = ?",
                    (SOURCE_TELEGRAM, "dyn"),
                ).fetchall()
                self.assertEqual(auth_rows, [])
            finally:
                release_auth.set()
                await manager.stop()
                local_store.close()

    async def test_generation_rejected_ingest_activation_keeps_ingest_running_false(self) -> None:
        from tele_mess_core.config import (
            AppConfig,
            LoggingConfig,
            ServerConfig,
            StorageConfig,
            TelegramConfig,
        )
        from tele_mess_core.models import AccountAuthRecord, AccountRecord
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "ingest_rejected_status.db"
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
                telegram=TelegramConfig(accounts=[self.config]),
            )
            entered_activate = asyncio.Event()
            release_activate = asyncio.Event()

            class PausingIngestClient:
                def __init__(self, pause_second_auth: bool = False) -> None:
                    self._connected = False
                    self._auth_calls = 0
                    self._pause_second_auth = pause_second_auth

                async def connect(self) -> None:
                    self._connected = True

                async def disconnect(self) -> None:
                    self._connected = False

                def is_connected(self) -> bool:
                    return self._connected

                async def is_user_authorized(self) -> bool:
                    self._auth_calls += 1
                    # Call #1 is supervisor connect check; call #2 is TelegramArchiveService.activate().
                    if self._pause_second_auth and self._auth_calls == 2:
                        entered_activate.set()
                        await release_activate.wait()
                    return True

                def on(self, event_builder: object):
                    return lambda fn: fn

                def iter_messages(self, cid: int, **kwargs):
                    return FakeBackfillIterator(messages=[])

                async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                    return []

            manager = TelegramRuntimeManager(
                app_config,
                local_store,
                client_factory=lambda cfg: PausingIngestClient(pause_second_auth=(cfg.account_id == "dyn")),
                ingest=True,
            )
            store2 = ArchiveStore(db_path)
            try:
                await manager.start()
                await asyncio.wait_for(entered_activate.wait(), timeout=2.0)
                dyn_runtime = manager._runtimes["dyn"]
                # Delete "dyn" from a second SQLite connection while activate() is paused.
                store2.delete_management_account(SOURCE_TELEGRAM, "dyn")
                self.assertIsNone(store2.get_management_account(SOURCE_TELEGRAM, "dyn"))

                release_activate.set()
                assert dyn_runtime._ingest_task is not None
                activated = await asyncio.wait_for(asyncio.shield(dyn_runtime._ingest_task), timeout=2.0)
                self.assertFalse(activated)
                await asyncio.sleep(0.03)
                self.assertFalse(dyn_runtime._ingest_active)
                self.assertFalse(dyn_runtime.status()["ingest_running"])
                self.assertIsNone(dyn_runtime._ingest_retry_task)
                assert dyn_runtime._ingest_service is not None
                self.assertIsNone(dyn_runtime._ingest_service._media_worker_task)
                self.assertIsNone(local_store.get_management_account(SOURCE_TELEGRAM, "dyn"))
            finally:
                release_activate.set()
                await manager.stop()
                store2.close()
                local_store.close()

    async def test_delivery_rechecks_account_generation_after_get_entity_before_sending(self) -> None:
        from tele_mess_core.config import (
            AppConfig,
            DailyDeliveryConfig,
            LoggingConfig,
            ServerConfig,
            StorageConfig,
            TelegramConfig,
        )
        from tele_mess_core.models import AccountAuthRecord, AccountRecord
        from tele_mess_core.telegram.manager import TelegramRuntimeManager
        from tele_mess_core.telegram.runtime import TelegramOperationError

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "delivery_after_get_entity.db"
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
                telegram=TelegramConfig(accounts=[self.config]),
            )
            entered_entity = asyncio.Event()
            release_entity = asyncio.Event()

            class EntityPausingClient:
                def __init__(self) -> None:
                    self._connected = False
                    self.send_count = 0

                async def connect(self) -> None:
                    self._connected = True

                async def disconnect(self) -> None:
                    self._connected = False

                def is_connected(self) -> bool:
                    return self._connected

                async def is_user_authorized(self) -> bool:
                    return True

                async def get_entity(self, origin_id: int):
                    entered_entity.set()
                    await release_entity.wait()
                    return SimpleNamespace(id=origin_id)

                async def send_message(self, entity, body: str, **kwargs):
                    self.send_count += 1
                    return SimpleNamespace(id=99)

                def on(self, event_builder: object):
                    return lambda fn: fn

            dyn_client = EntityPausingClient()
            manager = TelegramRuntimeManager(
                app_config,
                local_store,
                client_factory=lambda cfg: dyn_client if cfg.account_id == "dyn" else EntityPausingClient(),
                ingest=False,
            )
            store2 = ArchiveStore(db_path)
            try:
                await manager.start()
                await asyncio.sleep(0.05)
                delivery_task = asyncio.create_task(
                    manager.execute(
                        "dyn",
                        "deliver_chunk",
                        delivery=DailyDeliveryConfig(origin_id=-1098),
                        content="daily summary",
                    )
                )
                await asyncio.wait_for(entered_entity.wait(), timeout=2.0)

                # Delete the account from a second SQLite connection AFTER _set_auth_state passed, during get_entity().
                store2.delete_management_account(SOURCE_TELEGRAM, "dyn")
                release_entity.set()
                with self.assertRaises(TelegramOperationError) as ctx:
                    await asyncio.wait_for(delivery_task, timeout=2.0)
                self.assertEqual(ctx.exception.code, "auth_state_conflict")
                self.assertEqual(dyn_client.send_count, 0)
            finally:
                release_entity.set()
                await manager.stop()
                store2.close()
                local_store.close()

    async def test_rejected_activation_disables_live_handlers_and_blocks_inflight_writes_into_recreated_account(
        self,
    ) -> None:
        from tele_mess_core.config import (
            AppConfig,
            LoggingConfig,
            ServerConfig,
            StorageConfig,
            TelegramConfig,
        )
        from tele_mess_core.models import AccountAuthRecord, AccountRecord
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "rejected_activation_handlers.db"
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
                telegram=TelegramConfig(accounts=[self.config]),
            )
            entered_activate = asyncio.Event()
            release_activate = asyncio.Event()
            captured_handlers: list[Any] = []

            class HandlerCapturingClient:
                def __init__(self, is_dyn: bool = False) -> None:
                    self._connected = False
                    self._auth_calls = 0
                    self._is_dyn = is_dyn

                async def connect(self) -> None:
                    self._connected = True

                async def disconnect(self) -> None:
                    self._connected = False

                def is_connected(self) -> bool:
                    return self._connected

                async def is_user_authorized(self) -> bool:
                    self._auth_calls += 1
                    if self._is_dyn and self._auth_calls == 2:
                        entered_activate.set()
                        await release_activate.wait()
                    return True

                def on(self, event_builder: object):
                    def decorator(fn):
                        if self._is_dyn:
                            captured_handlers.append((type(event_builder).__name__, fn))
                        return fn

                    return decorator

                def iter_messages(self, cid: int, **kwargs):
                    return FakeBackfillIterator(messages=[])

                async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                    return []

            manager = TelegramRuntimeManager(
                app_config,
                local_store,
                client_factory=lambda cfg: HandlerCapturingClient(is_dyn=(cfg.account_id == "dyn")),
                ingest=True,
            )
            store2 = ArchiveStore(db_path)
            try:
                await manager.start()
                await asyncio.wait_for(entered_activate.wait(), timeout=2.0)
                dyn_runtime = manager._runtimes["dyn"]
                assert dyn_runtime._ingest_service is not None
                old_service = dyn_runtime._ingest_service

                # Delete and recreate "dyn" with media backup policy enabled on the new generation.
                store2.delete_management_account(SOURCE_TELEGRAM, "dyn")
                store2.upsert_account(AccountRecord(SOURCE_TELEGRAM, "dyn", "Dynamic Recreated", "telegram"))
                store2.upsert_account_auth(
                    AccountAuthRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="dyn",
                        auth_state="authorized",
                        session_name="dyn_new",
                        session_dir=str(self.config.session_dir),
                    )
                )
                store2.set_backup_policy(
                    BackupPolicyRecord(SOURCE_TELEGRAM, "dyn", -1097, enabled=True, download_media=True)
                )

                # Release old activate(): rejected by generation fencing and disables old handlers.
                release_activate.set()
                assert dyn_runtime._ingest_task is not None
                self.assertFalse(await asyncio.wait_for(asyncio.shield(dyn_runtime._ingest_task), timeout=2.0))
                self.assertFalse(dyn_runtime.status()["ingest_running"])
                self.assertTrue(old_service._disabled)

                # Invoking the previously registered NewMessage callback MUST NOT write message or media job.
                on_new = next(fn for name, fn in captured_handlers if name == "NewMessage")
                stale_msg = FakeMessage(501, -1097, text="stale", media=MessageMediaDocument())
                await on_new(SimpleNamespace(message=stale_msg))
                self.assertIsNone(local_store.get_message(SOURCE_TELEGRAM, "dyn", -1097, 501))
                self.assertEqual(local_store.list_media_download_jobs(account_id="dyn"), [])

                # Even an already-started in-flight write (bypassing _disabled) is rejected in SQLite by generation.
                old_service._closed = False
                old_service._disabled = False
                self.assertFalse(await old_service._store_message(stale_msg, event_type="new"))
                self.assertIsNone(local_store.get_message(SOURCE_TELEGRAM, "dyn", -1097, 501))
                self.assertEqual(local_store.list_media_download_jobs(account_id="dyn"), [])
            finally:
                release_activate.set()
                await manager.stop()
                store2.close()
                local_store.close()

    async def test_stale_backfill_does_not_advance_recreated_account_cursor_and_stops(self) -> None:
        from tele_mess_core.models import AccountAuthRecord, AccountRecord

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "stale_backfill_cursor.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            store2 = ArchiveStore(db_path)
            entered_page = asyncio.Event()
            release_page = asyncio.Event()
            try:
                local_store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "dyn", "Dyn V1", "telegram"))
                local_store.upsert_account_auth(
                    AccountAuthRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="dyn",
                        auth_state="authorized",
                        session_name="dyn_v1",
                        session_dir=str(self.config.session_dir),
                    )
                )
                old_gen = local_store.get_account_generation(SOURCE_TELEGRAM, "dyn")
                local_store.set_backup_policy(
                    BackupPolicyRecord(SOURCE_TELEGRAM, "dyn", -1096, enabled=True)
                )

                history_msg = FakeMessage(211, -1096, text="history 211")

                class PausingBackfillClient:
                    async def get_messages(self, cid: int, **kwargs):
                        return [history_msg]

                    def iter_messages(self, cid: int, **kwargs):
                        async def _gen():
                            entered_page.set()
                            await release_page.wait()
                            yield history_msg

                        return _gen()

                old_cfg = TelegramAccountConfig(
                    account_id="dyn",
                    api_id=1,
                    api_hash="hash",
                    session_name="dyn_v1",
                    session_dir=self.config.session_dir,
                )
                old_service = TelegramArchiveService(
                    old_cfg,
                    local_store,
                    backfill=BackfillConfig(enabled=True, initial_limit=50),
                    account_generation=old_gen,
                )
                old_service.client = PausingBackfillClient()

                backfill_task = asyncio.create_task(old_service.refresh_capture_targets())
                await asyncio.wait_for(entered_page.wait(), timeout=2.0)

                # Delete and recreate "dyn" while old backfill is paused mid-history-fetch.
                store2.delete_management_account(SOURCE_TELEGRAM, "dyn")
                store2.upsert_account(AccountRecord(SOURCE_TELEGRAM, "dyn", "Dyn V2", "telegram"))
                store2.upsert_account_auth(
                    AccountAuthRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="dyn",
                        auth_state="authorized",
                        session_name="dyn_v2",
                        session_dir=str(self.config.session_dir),
                    )
                )
                new_gen = store2.get_account_generation(SOURCE_TELEGRAM, "dyn")
                self.assertGreater(new_gen, old_gen)
                store2.set_backup_policy(
                    BackupPolicyRecord(SOURCE_TELEGRAM, "dyn", -1096, enabled=True)
                )

                # Release old backfill: must write 0 messages, leave recreated cursor untouched, and disable itself.
                release_page.set()
                await asyncio.wait_for(backfill_task, timeout=2.0)
                self.assertTrue(old_service._disabled)
                self.assertTrue(old_service._closed)
                self.assertIsNone(local_store.get_message(SOURCE_TELEGRAM, "dyn", -1096, 211))
                self.assertIsNone(local_store.get_capture_cursor(SOURCE_TELEGRAM, "dyn", -1096, 0))

                # New-generation runtime backfills normally and captures message 211.
                class NormalBackfillClient:
                    async def get_messages(self, cid: int, **kwargs):
                        return [history_msg]

                    def iter_messages(self, cid: int, **kwargs):
                        return FakeBackfillIterator(messages=[history_msg])

                new_service = TelegramArchiveService(
                    old_cfg,
                    local_store,
                    backfill=BackfillConfig(enabled=True, initial_limit=50),
                    account_generation=new_gen,
                )
                new_service.client = NormalBackfillClient()
                await new_service.refresh_capture_targets()
                stored = local_store.get_message(SOURCE_TELEGRAM, "dyn", -1096, 211)
                self.assertIsNotNone(stored)
                cursor = local_store.get_capture_cursor(SOURCE_TELEGRAM, "dyn", -1096, 0)
                self.assertIsNotNone(cursor)
                assert cursor is not None
                self.assertEqual(cursor["history_scanned_through_id"], 211)
                self.assertEqual(cursor["backfill_status"], "completed")
            finally:
                release_page.set()
                store2.close()
                local_store.close()

    async def test_mark_deleted_and_update_reactions_enforce_generation_inside_immediate_transaction(self) -> None:
        from unittest import mock
        from tele_mess_core.models import AccountAuthRecord, AccountRecord

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "delete_reaction_immediate_tx.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            try:
                local_store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "dyn", "Dyn V1", "telegram"))
                local_store.upsert_account_auth(
                    AccountAuthRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="dyn",
                        auth_state="authorized",
                        session_name="dyn_v1",
                        session_dir=str(self.config.session_dir),
                    )
                )
                old_gen = local_store.get_account_generation(SOURCE_TELEGRAM, "dyn")
                local_store.delete_management_account(SOURCE_TELEGRAM, "dyn")
                local_store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "dyn", "Dyn V2", "telegram"))
                local_store.upsert_account_auth(
                    AccountAuthRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="dyn",
                        auth_state="authorized",
                        session_name="dyn_v2",
                        session_dir=str(self.config.session_dir),
                    )
                )
                new_gen = local_store.get_account_generation(SOURCE_TELEGRAM, "dyn")
                local_store.set_backup_policy(
                    BackupPolicyRecord(SOURCE_TELEGRAM, "dyn", -1094, enabled=True, download_media=True)
                )

                new_cfg = TelegramAccountConfig(
                    account_id="dyn",
                    api_id=1,
                    api_hash="hash",
                    session_name="dyn_v2",
                    session_dir=self.config.session_dir,
                )
                new_service = TelegramArchiveService(
                    new_cfg,
                    local_store,
                    account_generation=new_gen,
                )
                msg = FakeMessage(601, -1094, text="fresh", media=MessageMediaDocument())
                self.assertTrue(await new_service._store_message(msg, event_type="new"))

                observed_in_tx: list[bool] = []
                orig_gen_match = local_store._account_generation_matches_unlocked

                def checking_gen_match(source: str, account_id: str, expected_generation: int) -> bool:
                    observed_in_tx.append(local_store._conn.in_transaction)
                    return orig_gen_match(source, account_id, expected_generation)

                with mock.patch.object(
                    local_store,
                    "_account_generation_matches_unlocked",
                    side_effect=checking_gen_match,
                ):
                    self.assertEqual(
                        local_store.mark_deleted(
                            SOURCE_TELEGRAM,
                            -1094,
                            [601],
                            account_id="dyn",
                            expected_generation=old_gen,
                        ),
                        [],
                    )
                    self.assertIsNone(
                        local_store.update_reactions(
                            SOURCE_TELEGRAM,
                            -1094,
                            601,
                            [{"emoji": "🔥", "count": 1}],
                            account_id="dyn",
                            expected_generation=old_gen,
                        )
                    )

                self.assertEqual(observed_in_tx, [True, True])
                self.assertFalse(local_store._conn.in_transaction)
                stored = local_store.get_message(SOURCE_TELEGRAM, "dyn", -1094, 601)
                self.assertIsNotNone(stored)
                assert stored is not None
                self.assertIsNone(stored["deleted_at"])
                self.assertIsNone(stored["reactions_json"])
                jobs = local_store.list_media_download_jobs(account_id="dyn")
                self.assertEqual(len(jobs), 1)
                self.assertEqual(jobs[0]["status"], "pending")
            finally:
                local_store.close()

    async def test_stale_media_worker_cannot_claim_or_cancel_recreated_account_job_and_exits(self) -> None:
        from tele_mess_core.models import AccountAuthRecord, AccountRecord

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "stale_media_worker.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            try:
                local_store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "dyn", "Dyn V1", "telegram"))
                local_store.upsert_account_auth(
                    AccountAuthRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="dyn",
                        auth_state="authorized",
                        session_name="dyn_v1",
                        session_dir=str(self.config.session_dir),
                    )
                )
                old_gen = local_store.get_account_generation(SOURCE_TELEGRAM, "dyn")
                local_store.delete_management_account(SOURCE_TELEGRAM, "dyn")
                local_store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "dyn", "Dyn V2", "telegram"))
                local_store.upsert_account_auth(
                    AccountAuthRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="dyn",
                        auth_state="authorized",
                        session_name="dyn_v2",
                        session_dir=str(self.config.session_dir),
                    )
                )
                new_gen = local_store.get_account_generation(SOURCE_TELEGRAM, "dyn")
                local_store.set_backup_policy(
                    BackupPolicyRecord(SOURCE_TELEGRAM, "dyn", -1095, enabled=True, download_media=True)
                )

                dyn_cfg = TelegramAccountConfig(
                    account_id="dyn",
                    api_id=1,
                    api_hash="hash",
                    session_name="dyn_v2",
                    session_dir=self.config.session_dir,
                )
                msg = FakeMessage(701, -1095, text="fresh media", media=MessageMediaDocument())
                new_service = TelegramArchiveService(
                    dyn_cfg,
                    local_store,
                    media_download=MediaDownloadConfig(max_attempts=2, retry_delay_seconds=0.01, stale_seconds=60.0),
                    account_generation=new_gen,
                )
                new_service.client = FakeMediaClient(msg)
                self.assertTrue(await new_service._store_message(msg, event_type="new"))

                # Old-generation media worker with empty/stale client cannot claim or cancel the new account's job.
                old_service = TelegramArchiveService(
                    dyn_cfg,
                    local_store,
                    media_download=MediaDownloadConfig(max_attempts=2, retry_delay_seconds=0.01, stale_seconds=60.0),
                    account_generation=old_gen,
                )
                old_service.client = FakeMediaClient()
                self.assertEqual(await old_service.process_pending_media_downloads(), 0)
                self.assertTrue(old_service._disabled)

                # Even if an old background worker loop starts while stale, it exits cleanly without claiming.
                old_service._closed = False
                old_service._disabled = False
                old_service._start_media_worker()
                assert old_service._media_worker_task is not None
                await asyncio.wait_for(old_service._media_worker_task, timeout=2.0)
                self.assertTrue(old_service._disabled)

                jobs_before = local_store.list_media_download_jobs(account_id="dyn")
                self.assertEqual(len(jobs_before), 1)
                self.assertEqual(jobs_before[0]["status"], "pending")

                # Even if an old worker somehow held the job_id/claim_token, stale generation writes are rejected.
                claimed = local_store.claim_media_download_job("dyn", expected_generation=new_gen)
                self.assertIsNotNone(claimed)
                assert claimed is not None
                job_id = str(claimed["job_id"])
                token = int(claimed["claim_token"])
                self.assertFalse(
                    local_store.heartbeat_media_download_job(
                        job_id, expected_claim_token=token, expected_generation=old_gen
                    )
                )
                self.assertEqual(
                    local_store.record_media_download_pending_path(
                        job_id,
                        expected_claim_token=token,
                        pending_file_path=str(Path(tmp) / "stale.bin"),
                        expected_generation=old_gen,
                    ),
                    "stale_claim",
                )
                self.assertFalse(
                    local_store.cancel_media_download_job(
                        job_id,
                        reason="media_unavailable",
                        expected_claim_token=token,
                        expected_generation=old_gen,
                    )
                )
                self.assertFalse(
                    local_store.fail_media_download_job(
                        job_id,
                        error="stale",
                        error_code="stale",
                        expected_claim_token=token,
                        expected_generation=old_gen,
                    )
                )
                self.assertIsNone(
                    local_store.retry_media_download_job(
                        job_id,
                        error="stale",
                        error_code="stale",
                        next_attempt_at="2020-01-01T00:00:00+00:00",
                        expected_claim_token=token,
                        expected_generation=old_gen,
                    )
                )
                self.assertFalse(
                    local_store.release_media_download_job(
                        job_id,
                        expected_claim_token=token,
                        expected_generation=old_gen,
                    )
                )
                # Release with current generation, then let new_service complete the download cleanly.
                self.assertTrue(
                    local_store.release_media_download_job(
                        job_id,
                        expected_claim_token=token,
                        expected_generation=new_gen,
                    )
                )
                self.assertEqual(await new_service.process_pending_media_downloads(), 1)
                final_job = local_store.get_media_download_job(job_id)
                assert final_job is not None
                self.assertEqual(final_job["status"], "completed")
                files = local_store.list_media_files(account_id="dyn", chat_id=-1095, message_id=701)
                self.assertEqual(len(files), 1)
                self.assertTrue(Path(files[0]["file_path"]).exists())
            finally:
                local_store.close()

    async def test_stale_staging_scan_thread_does_not_fence_recreated_account_download_lease(self) -> None:
        from datetime import timedelta
        import threading
        from unittest import mock
        from tele_mess_core.models import AccountAuthRecord, AccountRecord

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "stale_staging_scan.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            store2 = ArchiveStore(db_path)
            scan_entered = threading.Event()
            release_scan = threading.Event()
            try:
                local_store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "dyn", "Dyn V1", "telegram"))
                local_store.upsert_account_auth(
                    AccountAuthRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="dyn",
                        auth_state="authorized",
                        session_name="dyn_v1",
                        session_dir=str(self.config.session_dir),
                    )
                )
                old_gen = local_store.get_account_generation(SOURCE_TELEGRAM, "dyn")
                chat_id = -1093
                media_chat_dir = db_path.parent / "media" / "dyn" / str(chat_id)
                media_chat_dir.mkdir(parents=True, exist_ok=True)

                dyn_cfg = TelegramAccountConfig(
                    account_id="dyn",
                    api_id=1,
                    api_hash="hash",
                    session_name="dyn_v1",
                    session_dir=self.config.session_dir,
                )
                # Old worker uses a 1s stale threshold; new worker will use a 300s lease.
                old_service = TelegramArchiveService(
                    dyn_cfg,
                    local_store,
                    media_download=MediaDownloadConfig(max_attempts=1, retry_delay_seconds=0.05, stale_seconds=1.0),
                    account_generation=old_gen,
                )

                orig_iterdir = Path.iterdir
                paused_once = {"done": False}

                def pausing_iterdir(path_self: Path):
                    if path_self == media_chat_dir and not paused_once["done"]:
                        paused_once["done"] = True
                        scan_entered.set()
                        release_scan.wait(timeout=5.0)
                    return orig_iterdir(path_self)

                loop = asyncio.get_running_loop()
                with mock.patch.object(Path, "iterdir", pausing_iterdir):
                    scan_future = loop.run_in_executor(None, old_service._cleanup_staging_dirs)
                    self.assertTrue(await loop.run_in_executor(None, scan_entered.wait, 2.0))

                    # Delete and recreate "dyn", enqueue and claim a new job with 300s lease.
                    store2.delete_management_account(SOURCE_TELEGRAM, "dyn")
                    store2.upsert_account(AccountRecord(SOURCE_TELEGRAM, "dyn", "Dyn V2", "telegram"))
                    store2.upsert_account_auth(
                        AccountAuthRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="dyn",
                            auth_state="authorized",
                            session_name="dyn_v2",
                            session_dir=str(self.config.session_dir),
                        )
                    )
                    new_gen = store2.get_account_generation(SOURCE_TELEGRAM, "dyn")
                    store2.set_backup_policy(
                        BackupPolicyRecord(SOURCE_TELEGRAM, "dyn", chat_id, enabled=True, download_media=True)
                    )
                    new_job = store2.enqueue_media_download_job(
                        account_id="dyn",
                        chat_id=chat_id,
                        message_id=801,
                        max_attempts=1,
                    )
                    assert new_job is not None
                    claimed = store2.claim_media_download_job(
                        "dyn",
                        stale_seconds=300.0,
                        expected_generation=new_gen,
                    )
                    assert claimed is not None
                    job_id = str(claimed["job_id"])
                    token = int(claimed["claim_token"])
                    # Age updated_at by 2 seconds: stale for old worker's 1s threshold, valid for new 300s lease.
                    two_sec_ago = (datetime.now(timezone.utc) - timedelta(seconds=2)).isoformat()
                    store2._conn.execute(
                        "UPDATE media_download_jobs SET updated_at = ? WHERE job_id = ?",
                        (two_sec_ago, job_id),
                    )
                    store2._conn.commit()
                    part_dir = media_chat_dir / f".part-{job_id}-t{token}"
                    part_dir.mkdir(parents=True, exist_ok=True)
                    part_file = part_dir / "payload.bin"
                    part_file.write_bytes(b"active-download")

                    # Resume old worker's paused staging scan thread.
                    release_scan.set()
                    await scan_future

                # New account's active download job and staging directory MUST remain untouched.
                job_after = store2.get_media_download_job(job_id)
                assert job_after is not None
                self.assertEqual(job_after["status"], "downloading")
                self.assertEqual(job_after["claim_token"], token)
                self.assertTrue(part_dir.is_dir())
                self.assertTrue(part_file.exists())

                # Direct fence call with stale expected_generation also refuses to fence inside transaction.
                self.assertFalse(
                    local_store.fence_stale_media_download_claim(
                        job_id,
                        expected_claim_token=token,
                        stale_seconds=1.0,
                        source=SOURCE_TELEGRAM,
                        account_id="dyn",
                        expected_generation=old_gen,
                    )
                )
                job_after_direct = store2.get_media_download_job(job_id)
                assert job_after_direct is not None
                self.assertEqual(job_after_direct["status"], "downloading")
            finally:
                release_scan.set()
                store2.close()
                local_store.close()

    async def test_stale_ingest_exit_updates_runtime_status_and_refresh_capture_returns_conflict(self) -> None:
        from tele_mess_core.config import (
            AppConfig,
            LoggingConfig,
            ServerConfig,
            StorageConfig,
            TelegramConfig,
        )
        from tele_mess_core.models import AccountAuthRecord, AccountRecord
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "stale_runtime_status.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            store2 = ArchiveStore(db_path)
            try:
                local_store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "dyn", "Dyn V1", "telegram"))
                local_store.upsert_account_auth(
                    AccountAuthRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="dyn",
                        auth_state="authorized",
                        session_name="dyn_v1",
                        session_dir=str(self.config.session_dir),
                    )
                )
                app_config = AppConfig(
                    storage=StorageConfig(database=db_path),
                    server=ServerConfig(),
                    logging=LoggingConfig(),
                    telegram=TelegramConfig(
                        accounts=[self.config],
                        media_download=MediaDownloadConfig(retry_delay_seconds=0.05, stale_seconds=60.0),
                    ),
                )

                class LiveClient:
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

                    def on(self, event_builder: object):
                        return lambda fn: fn

                    def iter_messages(self, cid: int, **kwargs):
                        return FakeBackfillIterator(messages=[])

                    async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                        return []

                manager = TelegramRuntimeManager(
                    app_config,
                    local_store,
                    client_factory=lambda _cfg: LiveClient(),
                    ingest=True,
                )
                try:
                    await manager.start()
                    deadline = asyncio.get_running_loop().time() + 2.0
                    while asyncio.get_running_loop().time() < deadline:
                        if "dyn" in manager._runtimes and manager._runtimes["dyn"].status()["ingest_running"]:
                            break
                        await asyncio.sleep(0.02)
                    dyn_runtime = manager._runtimes["dyn"]
                    self.assertTrue(dyn_runtime.status()["ingest_running"])
                    assert dyn_runtime._ingest_service is not None
                    old_service = dyn_runtime._ingest_service
                    worker_task = old_service._media_worker_task
                    assert worker_task is not None

                    # Delete and recreate "dyn" while runtime is actively running.
                    store2.delete_management_account(SOURCE_TELEGRAM, "dyn")
                    store2.upsert_account(AccountRecord(SOURCE_TELEGRAM, "dyn", "Dyn V2", "telegram"))
                    store2.upsert_account_auth(
                        AccountAuthRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="dyn",
                            auth_state="authorized",
                            session_name="dyn_v2",
                            session_dir=str(self.config.session_dir),
                        )
                    )

                    # Old media worker detects stale generation, disables ingest, and exits.
                    await asyncio.wait_for(asyncio.shield(worker_task), timeout=2.0)
                    self.assertTrue(old_service._disabled)
                    self.assertFalse(dyn_runtime.status()["ingest_running"])

                    # Subsequent refresh_capture MUST report conflict, never refreshed.
                    refresh_res = await manager.execute("dyn", "refresh_capture")
                    self.assertEqual(refresh_res["status"], "conflict")
                    self.assertFalse(dyn_runtime.status()["ingest_running"])
                finally:
                    await manager.stop()
            finally:
                store2.close()
                local_store.close()

    async def test_deleted_account_cleanup_does_not_fence_recreated_other_account_download_lease(self) -> None:
        from datetime import timedelta
        import threading
        from unittest import mock
        from tele_mess_core.models import AccountAuthRecord, AccountRecord

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "deleted_cleanup_recreate_race.db"
            local_store = ArchiveStore(db_path)
            local_store.initialize()
            store2 = ArchiveStore(db_path)
            try:
                # Active scanner account "main"; "other" is initially deleted on disk with a leftover chat dir.
                local_store.upsert_account(AccountRecord(SOURCE_TELEGRAM, "main", "Main", "telegram"))
                local_store.upsert_account_auth(
                    AccountAuthRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="main",
                        auth_state="authorized",
                        session_name="main",
                        session_dir=str(self.config.session_dir),
                    )
                )
                main_gen = local_store.get_account_generation(SOURCE_TELEGRAM, "main")
                chat_id = -1092
                other_chat_dir = db_path.parent / "media" / "other" / str(chat_id)
                other_chat_dir.mkdir(parents=True, exist_ok=True)
                # Also create a truly deleted third account with an orphan staging dir to verify cleanup still works.
                gone_part_dir = db_path.parent / "media" / "gone" / str(chat_id) / ".part-mdj_deadbeef0001-t1"
                gone_part_dir.mkdir(parents=True, exist_ok=True)
                (gone_part_dir / "orphan.bin").write_bytes(b"orphan")

                loop = asyncio.get_running_loop()
                orig_iterdir = Path.iterdir

                for mode in ("account_scan", "global_cleanup"):
                    # Reset "other" to deleted before starting the scan so it is absent from active_accounts snapshot.
                    store2.delete_management_account(SOURCE_TELEGRAM, "other")
                    other_chat_dir.mkdir(parents=True, exist_ok=True)
                    scan_entered = threading.Event()
                    release_scan = threading.Event()
                    paused = {"done": False}

                    def pausing_iterdir(path_self: Path):
                        if path_self == other_chat_dir and not paused["done"]:
                            paused["done"] = True
                            scan_entered.set()
                            release_scan.wait(timeout=5.0)
                        return orig_iterdir(path_self)

                    with mock.patch.object(Path, "iterdir", pausing_iterdir):
                        if mode == "account_scan":
                            scan_future = loop.run_in_executor(
                                None,
                                lambda: local_store.cleanup_orphan_media_staging_dirs(
                                    account_id="main",
                                    source=SOURCE_TELEGRAM,
                                    stale_seconds=1.0,
                                    include_deleted_accounts=True,
                                    expected_generation=main_gen,
                                ),
                            )
                        else:
                            scan_future = loop.run_in_executor(
                                None,
                                lambda: local_store.cleanup_deleted_account_media_artifacts(
                                    source=SOURCE_TELEGRAM,
                                    stale_seconds=1.0,
                                ),
                            )
                        self.assertTrue(await loop.run_in_executor(None, scan_entered.wait, 2.0))

                        # Recreate "other" on a second connection and claim a fresh job with a 300s lease.
                        store2.upsert_account(AccountRecord(SOURCE_TELEGRAM, "other", "Other Recreated", "telegram"))
                        store2.upsert_account_auth(
                            AccountAuthRecord(
                                source=SOURCE_TELEGRAM,
                                account_id="other",
                                auth_state="authorized",
                                session_name="other_new",
                                session_dir=str(self.config.session_dir),
                            )
                        )
                        other_gen = store2.get_account_generation(SOURCE_TELEGRAM, "other")
                        store2.set_backup_policy(
                            BackupPolicyRecord(SOURCE_TELEGRAM, "other", chat_id, enabled=True, download_media=True)
                        )
                        new_job = store2.enqueue_media_download_job(
                            account_id="other",
                            chat_id=chat_id,
                            message_id=901 if mode == "account_scan" else 902,
                            max_attempts=1,
                        )
                        assert new_job is not None
                        claimed = store2.claim_media_download_job(
                            "other",
                            stale_seconds=300.0,
                            expected_generation=other_gen,
                        )
                        assert claimed is not None
                        job_id = str(claimed["job_id"])
                        token = int(claimed["claim_token"])
                        two_sec_ago = (datetime.now(timezone.utc) - timedelta(seconds=2)).isoformat()
                        store2._conn.execute(
                            "UPDATE media_download_jobs SET updated_at = ? WHERE job_id = ?",
                            (two_sec_ago, job_id),
                        )
                        store2._conn.commit()
                        part_dir = other_chat_dir / f".part-{job_id}-t{token}"
                        part_dir.mkdir(parents=True, exist_ok=True)
                        part_file = part_dir / "active.bin"
                        part_file.write_bytes(b"in-flight")

                        # Resume paused scan; it MUST NOT fence "other"'s job or delete its staging directory.
                        release_scan.set()
                        await scan_future

                    job_after = store2.get_media_download_job(job_id)
                    assert job_after is not None
                    self.assertEqual(job_after["status"], "downloading", msg=f"mode={mode}")
                    self.assertEqual(job_after["claim_token"], token, msg=f"mode={mode}")
                    self.assertTrue(part_dir.is_dir(), msg=f"mode={mode}")
                    self.assertTrue(part_file.exists(), msg=f"mode={mode}")

                # Truly deleted account "gone" had its orphan staging directory cleaned up.
                self.assertFalse(gone_part_dir.exists())
            finally:
                store2.close()
                local_store.close()
