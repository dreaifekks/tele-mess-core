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


class TelegramIngestPolicyTest(_TelegramIngestTestBase):
    async def test_store_message_applies_capture_policy_and_cursor(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                enabled=True,
                capture_text=False,
                capture_media_metadata=False,
                download_media=False,
            )
        )

        stored = await self.service._store_message(FakeMessage(10, -1001, media=object()), event_type="new")
        self.assertTrue(stored)
        messages = self.store.list_messages_after(after_event_seq=0)["items"]
        self.assertIsNone(messages[0]["text"])
        self.assertEqual(messages[0]["has_media"], 0)
        self.assertIsNone(messages[0]["media_kind"])
        self.assertIsNone(messages[0]["raw_json"])
        cursor = self.store.get_capture_cursor(SOURCE_TELEGRAM, "main", -1001)
        self.assertIsNotNone(cursor)
        assert cursor is not None
        self.assertEqual(cursor["last_message_id"], 10)

    async def test_disabled_policy_skips_message(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1002,
                enabled=False,
            )
        )

        stored = await self.service._store_message(FakeMessage(11, -1002), event_type="new")
        self.assertFalse(stored)
        self.assertEqual(self.store.state()["message_count"], 0)

    async def test_missing_policy_skips_message_by_default(self) -> None:
        stored = await self.service._store_message(FakeMessage(15, -1006), event_type="new")

        self.assertFalse(stored)
        self.assertEqual(self.store.state()["message_count"], 0)

    async def test_topic_policy_captures_topic_message_without_parent_policy(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                topic_id=42,
                enabled=True,
            )
        )
        reply_to = SimpleNamespace(reply_to_top_id=42, reply_to_msg_id=100)

        stored = await self.service._store_message(FakeMessage(20, -1001, reply_to=reply_to), event_type="new")

        self.assertTrue(stored)
        latest = self.store.list_latest_messages()["items"]
        self.assertEqual(latest[0]["message_id"], 20)
        self.assertEqual(latest[0]["topic_id"], 42)
        cursor = self.store.get_capture_cursor(SOURCE_TELEGRAM, "main", -1001, 42)
        self.assertIsNotNone(cursor)
        assert cursor is not None
        self.assertEqual(cursor["last_message_id"], 20)

    def test_capture_targets_include_enabled_management_policies(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(source=SOURCE_TELEGRAM, account_id="main", origin_id=-1002, enabled=True)
        )
        self.store.set_backup_policy(
            BackupPolicyRecord(source=SOURCE_TELEGRAM, account_id="main", origin_id=-1003, topic_id=42, enabled=True)
        )
        self.store.set_backup_policy(
            BackupPolicyRecord(source=SOURCE_TELEGRAM, account_id="main", origin_id=-1004, enabled=False)
        )

        targets = self.service._capture_targets()

        self.assertEqual({(target.chat_id, target.topic_id) for target in targets}, {(-1002, 0), (-1003, 42)})

    async def test_download_media_policy_writes_media_file(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1003,
                enabled=True,
                capture_text=True,
                capture_media_metadata=True,
                download_media=True,
            )
        )
        message = FakeMessage(12, -1003, media=MessageMediaDocument())
        client = FakeMediaClient(message)
        self.service.client = client

        stored = await self.service._store_message(message, event_type="new")
        self.assertTrue(stored)
        # Ingest only enqueues; download runs asynchronously in the media worker.
        self.assertEqual(message.download_attempts, 0)
        self.assertEqual(self.store.state()["media_download_pending"], 1)

        await self.service.process_pending_media_downloads()
        self.assertEqual(client.refresh_calls, [(-1003, 12)])
        files = self.store.list_media_files(account_id="main", chat_id=-1003, message_id=12)
        self.assertEqual(len(files), 1)
        self.assertTrue(Path(files[0]["file_path"]).exists())
        self.assertEqual(files[0]["file_size"], 5)
        self.assertEqual(self.store.state()["media_download_pending"], 0)

    async def test_backfill_does_not_redownload_existing_media(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1019,
                enabled=True,
                download_media=True,
            )
        )
        message = FakeMessage(23, -1019, media=MessageMediaDocument())
        self.service.client = FakeMediaClient(message)

        await self.service._store_message(message, event_type="new")
        await self.service.process_pending_media_downloads()
        await self.service._store_message(message, event_type="backfill")
        await self.service.process_pending_media_downloads()

        self.assertEqual(message.download_attempts, 1)
        files = self.store.list_media_files(account_id="main", chat_id=-1019, message_id=23)
        self.assertEqual(len(files), 1)

    async def test_sticker_is_stored_as_emoji_when_download_media_is_enabled(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1010,
                enabled=True,
                capture_text=True,
                capture_media_metadata=True,
                download_media=True,
            )
        )
        message = FakeMessage(
            18,
            -1010,
            text="",
            media=MessageMediaDocument(Document(attributes=[DocumentAttributeSticker("🙂")])),
        )

        stored = await self.service._store_message(message, event_type="new")

        self.assertTrue(stored)
        self.assertEqual(message.download_attempts, 0)
        files = self.store.list_media_files(account_id="main", chat_id=-1010, message_id=18)
        self.assertEqual(files, [])
        messages = self.store.list_messages_after(after_event_seq=0)["items"]
        self.assertEqual(messages[0]["text"], "🙂")
        self.assertEqual(messages[0]["has_media"], 0)
        self.assertIsNone(messages[0]["media_kind"])
        self.assertIsNone(messages[0]["grouped_id"])
        self.assertIsNone(messages[0]["raw_json"])
        self.assertEqual(self.store.list_operation_events(account_id="main"), [])

    async def test_download_stickers_downloads_file_independently_of_download_media(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1012,
                enabled=True,
                download_media=False,
                download_stickers=True,
            )
        )
        message = FakeMessage(
            24,
            -1012,
            text="",
            media=MessageMediaDocument(Document(attributes=[DocumentAttributeSticker("🙃")])),
        )
        self.service.client = FakeMediaClient(message)

        stored = await self.service._store_message(message, event_type="new")
        await self.service.process_pending_media_downloads()

        self.assertTrue(stored)
        self.assertEqual(message.download_attempts, 1)
        files = self.store.list_media_files(account_id="main", chat_id=-1012, message_id=24)
        self.assertEqual(len(files), 1)
        self.assertTrue(Path(files[0]["file_path"]).exists())
        self.assertEqual(files[0]["file_size"], 5)
        messages = self.store.list_messages_after(after_event_seq=0)["items"]
        self.assertEqual(messages[0]["text"], "🙃")
        self.assertEqual(messages[0]["has_media"], 1)
        self.assertEqual(messages[0]["media_kind"], "MessageMediaDocument")
        self.assertEqual(messages[0]["grouped_id"], "99")
        self.assertIsNotNone(messages[0]["raw_json"])
        cursor = self.store.get_capture_cursor(SOURCE_TELEGRAM, "main", -1012)
        self.assertIsNotNone(cursor)
        assert cursor is not None
        self.assertEqual(cursor["last_message_id"], 24)

    async def test_custom_emoji_document_is_stored_from_attribute_alt(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1011,
                enabled=True,
                capture_text=False,
                download_media=True,
            )
        )
        message = FakeMessage(
            19,
            -1011,
            text="",
            media=MessageMediaDocument(Document(attributes=[DocumentAttributeCustomEmoji("🔥")])),
        )

        stored = await self.service._store_message(message, event_type="new")

        self.assertTrue(stored)
        self.assertEqual(message.download_attempts, 0)
        self.assertEqual(self.store.list_media_files(account_id="main", chat_id=-1011, message_id=19), [])
        messages = self.store.list_messages_after(after_event_seq=0)["items"]
        self.assertEqual(messages[0]["text"], "🔥")
        self.assertEqual(messages[0]["has_media"], 0)
        self.assertIsNone(messages[0]["media_kind"])
        self.assertIsNone(messages[0]["raw_json"])
        self.assertEqual(self.store.list_operation_events(account_id="main"), [])

    async def test_sticker_without_alt_uses_compact_fallback(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1013,
                enabled=True,
            )
        )
        message = FakeMessage(
            25,
            -1013,
            text="",
            media=MessageMediaDocument(Document(attributes=[DocumentAttributeSticker()])),
        )

        stored = await self.service._store_message(message, event_type="new")

        self.assertTrue(stored)
        messages = self.store.list_messages_after(after_event_seq=0)["items"]
        self.assertEqual(messages[0]["text"], "[sticker]")
        self.assertEqual(messages[0]["has_media"], 0)
        self.assertEqual(message.download_attempts, 0)

    async def test_download_media_retries_and_records_recovered_attempt(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1004,
                enabled=True,
                download_media=True,
            )
        )
        message = FakeMessage(13, -1004, media=MessageMediaDocument(), fail_download_times=1)
        self.service.client = FakeMediaClient(message)

        stored = await self.service._store_message(message, event_type="new")
        await self.service.process_pending_media_downloads()

        self.assertTrue(stored)
        self.assertEqual(message.download_attempts, 2)
        files = self.store.list_media_files(account_id="main", chat_id=-1004, message_id=13)
        self.assertEqual(len(files), 1)
        events = self.store.list_operation_events(account_id="main")
        self.assertEqual(events[0]["operation"], "media_download")
        self.assertEqual(events[0]["status"], "ok")

    async def test_download_media_failure_records_operation_event(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1005,
                enabled=True,
                download_media=True,
            )
        )
        message = FakeMessage(14, -1005, media=MessageMediaDocument(), fail_download_times=3)
        self.service.client = FakeMediaClient(message)

        stored = await self.service._store_message(message, event_type="new")
        await self.service.process_pending_media_downloads()

        self.assertTrue(stored)
        self.assertEqual(message.download_attempts, 3)
        self.assertEqual(self.store.list_media_files(account_id="main", chat_id=-1005, message_id=14), [])
        events = self.store.list_operation_events(account_id="main", status="failed")
        self.assertEqual(events[0]["operation"], "media_download")
        self.assertEqual(events[0]["error_code"], "media_download_failed")
        self.assertEqual(self.store.state()["media_download_failed"], 1)

    async def test_pending_webpage_preview_does_not_attempt_media_download(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1006,
                enabled=True,
                download_media=True,
            )
        )
        message = FakeMessage(16, -1006, media=MessageMediaWebPage(WebPagePending()))

        stored = await self.service._store_message(message, event_type="new")

        self.assertTrue(stored)
        self.assertEqual(message.download_attempts, 0)
        self.assertEqual(self.store.list_media_files(account_id="main", chat_id=-1006, message_id=16), [])
        self.assertEqual(self.store.list_operation_events(account_id="main"), [])

    async def test_webpage_preview_with_file_media_still_downloads(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1007,
                enabled=True,
                download_media=True,
            )
        )
        message = FakeMessage(17, -1007, media=MessageMediaWebPage(WebPage(photo=object())))
        self.service.client = FakeMediaClient(message)

        stored = await self.service._store_message(message, event_type="new")
        await self.service.process_pending_media_downloads()

        self.assertTrue(stored)
        self.assertEqual(message.download_attempts, 1)
        files = self.store.list_media_files(account_id="main", chat_id=-1007, message_id=17)
        self.assertEqual(len(files), 1)

    async def test_archived_topic_and_archived_parent_are_not_ingested_or_backfilled(self) -> None:
        from tele_mess_core.models import OriginRecord

        self.store.upsert_origin(OriginRecord(SOURCE_TELEGRAM, "main", -2010, "group", title="Forum", is_forum=True))
        self.store.upsert_origin(
            OriginRecord(SOURCE_TELEGRAM, "main", -2010, "topic", topic_id=10, parent_origin_id=-2010, title="Active")
        )
        self.store.upsert_origin(
            OriginRecord(SOURCE_TELEGRAM, "main", -2010, "topic", topic_id=11, parent_origin_id=-2010, title="Archived")
        )
        self.store.set_backup_policy(BackupPolicyRecord(SOURCE_TELEGRAM, "main", -2010, enabled=True))
        self.store.archive_origin(SOURCE_TELEGRAM, "main", -2010, topic_id=11, archived=True)

        stored_active = await self.service._store_message(
            FakeMessage(1, -2010, text="active topic", reply_to=SimpleNamespace(reply_to_top_id=10)),
            event_type="new",
        )
        stored_archived = await self.service._store_message(
            FakeMessage(2, -2010, text="archived topic", reply_to=SimpleNamespace(reply_to_top_id=11)),
            event_type="new",
        )
        self.assertTrue(stored_active)
        self.assertFalse(stored_archived)

        # Archiving parent blocks even a child topic that has an explicit enabled=True policy.
        self.store.set_backup_policy(BackupPolicyRecord(SOURCE_TELEGRAM, "main", -2010, topic_id=10, enabled=True))
        self.store.archive_origin(SOURCE_TELEGRAM, "main", -2010, topic_id=0, archived=True)
        stored_under_archived_parent = await self.service._store_message(
            FakeMessage(3, -2010, text="parent archived", reply_to=SimpleNamespace(reply_to_top_id=10)),
            event_type="new",
        )
        self.assertFalse(stored_under_archived_parent)
        self.assertEqual(self.service._capture_targets(), [])

    async def test_delete_and_reaction_handlers_skip_unarchived_messages_and_update_archived_ones(self) -> None:
        from telethon.tl.types import PeerChannel, ReactionCount, ReactionEmoji, MessageReactions, UpdateMessageReactions

        handlers: list[tuple[object, object]] = []

        class HandlerClient:
            def on(self, event_builder: object):
                def decorator(fn: object):
                    handlers.append((event_builder, fn))
                    return fn
                return decorator

        self.service.register_handlers(HandlerClient())
        on_delete = handlers[2][1]
        on_raw = handlers[3][1]
        assert callable(on_delete) and callable(on_raw)

        # Unarchived messages in an enabled chat must NOT produce tombstone/skeleton rows or orphan events.
        chat_id = -1000000000555
        self.store.set_backup_policy(BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True))
        await on_delete(SimpleNamespace(chat_id=chat_id, deleted_ids=[777]))
        reaction_update = UpdateMessageReactions(
            peer=PeerChannel(channel_id=555),
            msg_id=888,
            reactions=MessageReactions(results=[ReactionCount(reaction=ReactionEmoji(emoticon="👍"), count=1)]),
        )
        await on_raw(reaction_update)
        self.assertEqual(self.store.list_messages_after(after_event_seq=0)["items"], [])
        self.assertEqual(self.store.list_events(after=0)["items"], [])

        # Existing archived message IS updated by delete and reaction handlers.
        stored = await self.service._store_message(FakeMessage(888, chat_id, text="real msg"), event_type="new")
        self.assertTrue(stored)
        await on_raw(reaction_update)
        await on_delete(SimpleNamespace(chat_id=chat_id, deleted_ids=[888]))
        items = self.store.list_latest_messages()["items"]
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["message_id"], 888)
        self.assertIsNotNone(items[0]["deleted_at"])
        self.assertIsNotNone(items[0]["reactions_json"])

    async def test_positive_peer_user_reaction_does_not_corrupt_channel_message(self) -> None:
        from telethon.tl.types import MessageReactions, PeerUser, ReactionCount, ReactionEmoji, UpdateMessageReactions
        from tele_mess_core.models import MessageRecord, utc_now_iso

        handlers: list[tuple[object, object]] = []

        class HandlerClient:
            def on(self, event_builder: object):
                def decorator(fn: object):
                    handlers.append((event_builder, fn))
                    return fn
                return decorator

        self.service.register_handlers(HandlerClient())
        on_raw = handlers[3][1]
        assert callable(on_raw)

        # Channel -1001234567890 has archived message 88; DM PeerUser(1234567890) does not.
        now = utc_now_iso()
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-1001234567890,
                message_id=88,
                sent_at=now,
                ingested_at=now,
                text="channel message 88",
            ),
            event_type="new",
        )
        dm_reaction = UpdateMessageReactions(
            peer=PeerUser(user_id=1234567890),
            msg_id=88,
            reactions=MessageReactions(results=[ReactionCount(reaction=ReactionEmoji(emoticon="🔥"), count=1)]),
        )
        await on_raw(dm_reaction)

        items = self.store.list_latest_messages()["items"]
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["chat_id"], -1001234567890)
        self.assertIsNone(items[0]["reactions_json"])
        self.assertFalse(self.store._conn.in_transaction)

    async def test_inflight_store_message_aborts_on_concurrent_delete_or_archive_and_handles_chatless_delete(self) -> None:
        from tele_mess_core.models import OriginRecord

        handlers: list[tuple[object, object]] = []

        class HandlerClient:
            def on(self, event_builder: object):
                def decorator(fn: object):
                    handlers.append((event_builder, fn))
                    return fn
                return decorator

        self.service.register_handlers(HandlerClient())
        on_delete = handlers[2][1]
        assert callable(on_delete)

        self.store.upsert_origin(OriginRecord(SOURCE_TELEGRAM, "main", -2020, "group", title="Forum", is_forum=True))
        self.store.upsert_origin(
            OriginRecord(SOURCE_TELEGRAM, "main", -2020, "topic", topic_id=5, parent_origin_id=-2020, title="Topic 5")
        )
        self.store.set_backup_policy(BackupPolicyRecord(SOURCE_TELEGRAM, "main", -2020, enabled=True))

        # 1) Concurrent delete while _store_message is paused in await get_sender().
        entered_del = asyncio.Event()
        release_del = asyncio.Event()

        class PausingMessage(FakeMessage):
            def __init__(self, *args, entered: asyncio.Event, release: asyncio.Event, **kwargs):
                super().__init__(*args, **kwargs)
                self._entered = entered
                self._release = release

            async def get_sender(self):
                self._entered.set()
                await self._release.wait()
                return await super().get_sender()

        msg1 = PausingMessage(
            101,
            -2020,
            text="deleted while in flight",
            reply_to=SimpleNamespace(reply_to_top_id=5),
            entered=entered_del,
            release=release_del,
        )
        task1 = asyncio.create_task(self.service._store_message(msg1, event_type="backfill"))
        await asyncio.wait_for(entered_del.wait(), timeout=1.0)
        await on_delete(SimpleNamespace(chat_id=-2020, deleted_ids=[101]))
        release_del.set()
        self.assertFalse(await task1)
        self.assertEqual(self.store.list_latest_messages()["items"], [])

        # 2) Concurrent topic archive while _store_message is paused in await get_sender().
        entered_arch = asyncio.Event()
        release_arch = asyncio.Event()
        msg2 = PausingMessage(
            102,
            -2020,
            text="archived while in flight",
            reply_to=SimpleNamespace(reply_to_top_id=5),
            entered=entered_arch,
            release=release_arch,
        )
        task2 = asyncio.create_task(self.service._store_message(msg2, event_type="backfill"))
        await asyncio.wait_for(entered_arch.wait(), timeout=1.0)
        self.store.archive_origin(SOURCE_TELEGRAM, "main", -2020, topic_id=5, archived=True)
        release_arch.set()
        self.assertFalse(await task2)
        self.assertEqual(self.store.list_latest_messages()["items"], [])

        # 3) Chatless delete (UpdateDeleteMessages with chat_id=None) marks DM & basic group messages.
        self.store.set_backup_policy(BackupPolicyRecord(SOURCE_TELEGRAM, "main", 9001, enabled=True))
        self.store.set_backup_policy(BackupPolicyRecord(SOURCE_TELEGRAM, "main", -500, enabled=True))
        self.assertTrue(await self.service._store_message(FakeMessage(10, 9001, text="dm"), event_type="new"))
        self.assertTrue(await self.service._store_message(FakeMessage(11, -500, text="group"), event_type="new"))
        await on_delete(SimpleNamespace(chat_id=None, deleted_ids=[10, 11, 999]))
        by_id = {item["message_id"]: item for item in self.store.list_latest_messages()["items"]}
        self.assertEqual(set(by_id), {10, 11})
        self.assertIsNotNone(by_id[10]["deleted_at"])
        self.assertIsNotNone(by_id[11]["deleted_at"])

    async def test_backfill_page_delete_cancels_queued_message_before_its_turn(self) -> None:
        handlers: list[tuple[object, object]] = []

        class BackfillHandlerClient:
            def __init__(self, messages: list[FakeMessage]) -> None:
                self._messages = messages

            def on(self, event_builder: object):
                def decorator(fn: object):
                    handlers.append((event_builder, fn))
                    return fn
                return decorator

            async def get_messages(self, chat_id: int, **kwargs):
                if kwargs.get("limit") == 1:
                    return [self._messages[-1]]
                return list(self._messages)

        entered_60 = asyncio.Event()
        release_60 = asyncio.Event()

        class PausingMessage(FakeMessage):
            async def get_sender(self):
                entered_60.set()
                await release_60.wait()
                return await super().get_sender()

        channel_id = -1001234567890
        msg60 = PausingMessage(60, channel_id, text="keep 60")
        msg61 = FakeMessage(61, channel_id, text="delete 61 while 60 paused")
        client = BackfillHandlerClient([msg60, msg61])
        self.service.register_handlers(client)
        on_delete = handlers[2][1]
        assert callable(on_delete)
        self.store.set_backup_policy(BackupPolicyRecord(SOURCE_TELEGRAM, "main", channel_id, enabled=True))

        task = asyncio.create_task(self.service.refresh_capture_targets())
        await asyncio.wait_for(entered_60.wait(), timeout=1.0)
        await on_delete(SimpleNamespace(chat_id=channel_id, deleted_ids=[61]))
        release_60.set()
        await asyncio.wait_for(task, timeout=2.0)

        items = self.store.list_latest_messages()["items"]
        self.assertEqual([item["message_id"] for item in items], [60])
        self.assertIsNone(items[0]["deleted_at"])

    async def test_chatless_delete_merges_db_and_inflight_candidates_before_uniqueness_check(self) -> None:
        handlers: list[tuple[object, object]] = []

        class HandlerClient:
            def on(self, event_builder: object):
                def decorator(fn: object):
                    handlers.append((event_builder, fn))
                    return fn
                return decorator

        self.service.register_handlers(HandlerClient())
        on_delete = handlers[2][1]
        assert callable(on_delete)

        self.store.set_backup_policy(BackupPolicyRecord(SOURCE_TELEGRAM, "main", 9001, enabled=True))
        self.store.set_backup_policy(BackupPolicyRecord(SOURCE_TELEGRAM, "main", -501, enabled=True))
        self.assertTrue(await self.service._store_message(FakeMessage(71, 9001, text="dm 71"), event_type="new"))

        entered = asyncio.Event()
        release = asyncio.Event()

        class PausingMessage(FakeMessage):
            async def get_sender(self):
                entered.set()
                await release.wait()
                return await super().get_sender()

        group_msg = PausingMessage(71, -501, text="group 71")
        task = asyncio.create_task(self.service._store_message(group_msg, event_type="new"))
        await asyncio.wait_for(entered.wait(), timeout=1.0)
        await on_delete(SimpleNamespace(chat_id=None, deleted_ids=[71]))
        release.set()
        self.assertTrue(await task)

        by_chat = {item["chat_id"]: item for item in self.store.list_latest_messages()["items"]}
        self.assertEqual(set(by_chat), {9001, -501})
        self.assertIsNone(by_chat[9001]["deleted_at"])
        self.assertIsNone(by_chat[-501]["deleted_at"])
        self.assertFalse(self.store._conn.in_transaction)

    async def test_inflight_policy_change_rebuilds_record_and_skips_media_download(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                SOURCE_TELEGRAM,
                "main",
                -1099,
                enabled=True,
                capture_text=True,
                capture_media_metadata=True,
                download_media=True,
            )
        )
        entered = asyncio.Event()
        release = asyncio.Event()
        download_calls: list[str] = []

        class PausingMediaMessage(FakeMessage):
            async def get_sender(self):
                entered.set()
                await release.wait()
                return await super().get_sender()

            async def download_media(self, file: str) -> str:
                download_calls.append(file)
                path = Path(file) / "should-not-download.jpg"
                path.write_bytes(b"img")
                return str(path)

        msg = PausingMediaMessage(
            81,
            -1099,
            text="secret body",
            media=MessageMediaDocument(),
        )
        task = asyncio.create_task(self.service._store_message(msg, event_type="new"))
        await asyncio.wait_for(entered.wait(), timeout=1.0)
        self.store.set_backup_policy(
            BackupPolicyRecord(
                SOURCE_TELEGRAM,
                "main",
                -1099,
                enabled=True,
                capture_text=False,
                capture_media_metadata=False,
                download_media=False,
            )
        )
        release.set()
        self.assertTrue(await task)

        items = self.store.list_latest_messages()["items"]
        self.assertEqual(len(items), 1)
        self.assertIsNone(items[0]["text"])
        self.assertFalse(items[0]["has_media"])
        self.assertIsNone(items[0]["media_kind"])
        self.assertIsNone(items[0]["raw_json"])
        self.assertEqual(download_calls, [])
        self.assertEqual(self.store.list_media_files(account_id="main", chat_id=-1099), [])

    async def test_backfill_iterator_registers_messages_as_yielded_before_next_batch(self) -> None:
        handlers: list[tuple[object, object]] = []
        yielded_first = asyncio.Event()
        release_second = asyncio.Event()
        channel_id = -1001234567891

        class PausingBatchIterator:
            def __init__(self, first: FakeMessage, second: FakeMessage) -> None:
                self._items = [first, second]
                self._index = 0

            def __aiter__(self):
                return self

            async def __anext__(self):
                if self._index == 0:
                    self._index += 1
                    return self._items[0]
                if self._index == 1:
                    self._index += 1
                    yielded_first.set()
                    await release_second.wait()
                    return self._items[1]
                raise StopAsyncIteration

        class PagedIterClient:
            def on(self, event_builder: object):
                def decorator(fn: object):
                    handlers.append((event_builder, fn))
                    return fn
                return decorator

            async def get_messages(self, chat_id: int, **kwargs):
                return [FakeMessage(92, channel_id, text="keep 92")]

            def iter_messages(self, chat_id: int, **kwargs):
                return PausingBatchIterator(
                    FakeMessage(91, channel_id, text="delete 91 between batches"),
                    FakeMessage(92, channel_id, text="keep 92"),
                )

        self.service.register_handlers(PagedIterClient())
        on_delete = handlers[2][1]
        assert callable(on_delete)
        self.store.set_backup_policy(BackupPolicyRecord(SOURCE_TELEGRAM, "main", channel_id, enabled=True))

        task = asyncio.create_task(self.service.refresh_capture_targets())
        await asyncio.wait_for(yielded_first.wait(), timeout=1.0)
        await on_delete(SimpleNamespace(chat_id=channel_id, deleted_ids=[91]))
        release_second.set()
        await asyncio.wait_for(task, timeout=2.0)

        items = self.store.list_latest_messages()["items"]
        self.assertEqual([item["message_id"] for item in items], [92])
        self.assertEqual(self.service._inflight_fetches, {})

    async def test_duplicate_inflight_cleanup_uses_identity_and_preserves_other_task(self) -> None:
        handlers: list[tuple[object, object]] = []

        class HandlerClient:
            def on(self, event_builder: object):
                def decorator(fn: object):
                    handlers.append((event_builder, fn))
                    return fn
                return decorator

        self.service.register_handlers(HandlerClient())
        on_delete = handlers[2][1]
        assert callable(on_delete)

        channel_id = -1001234567892
        self.store.set_backup_policy(BackupPolicyRecord(SOURCE_TELEGRAM, "main", channel_id, enabled=True))

        entered = asyncio.Event()
        release = asyncio.Event()

        class PausingRealtimeMessage(FakeMessage):
            async def get_sender(self):
                entered.set()
                await release.wait()
                return await super().get_sender()

        live_msg = PausingRealtimeMessage(95, channel_id, text="live 95")
        live_task = asyncio.create_task(self.service._store_message(live_msg, event_type="new"))
        await asyncio.wait_for(entered.wait(), timeout=1.0)

        # Duplicate backfill skips while policy is temporarily disabled and cleans up its own state twice.
        self.store.set_backup_policy(BackupPolicyRecord(SOURCE_TELEGRAM, "main", channel_id, enabled=False))
        dup_msg = FakeMessage(95, channel_id, text="dup 95")
        dup_state = self.service._register_inflight_fetch(channel_id, 95)
        await self.service._store_backfill_page([(dup_msg, dup_state)], type("FakeService", (), {}))

        # Re-enable policy and deliver delete for 95; live task must still be fenced.
        self.store.set_backup_policy(BackupPolicyRecord(SOURCE_TELEGRAM, "main", channel_id, enabled=True))
        await on_delete(SimpleNamespace(chat_id=channel_id, deleted_ids=[95]))
        release.set()
        self.assertFalse(await live_task)
        self.assertEqual(self.store.list_latest_messages()["items"], [])
        self.assertEqual(self.service._inflight_fetches, {})

    async def test_store_message_coalesces_chat_user_and_cursor_in_single_transaction(self) -> None:
        from tele_mess_core.models import OriginRecord

        chat_id = -1091
        self.store.upsert_origin(OriginRecord(SOURCE_TELEGRAM, "main", chat_id, "group", title="Single Tx Chat"))
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        msg = FakeMessage(950, chat_id, text="coalesced write", media=MessageMediaDocument())

        begin_immediate_count = 0

        def trace_sql(statement: str) -> None:
            nonlocal begin_immediate_count
            if statement.strip().upper() == "BEGIN IMMEDIATE":
                begin_immediate_count += 1

        self.store._conn.set_trace_callback(trace_sql)
        try:
            stored = await self.service._store_message(msg, event_type="new")
        finally:
            self.store._conn.set_trace_callback(None)

        self.assertTrue(stored)
        self.assertEqual(begin_immediate_count, 1)
        self.assertIsNotNone(self.store.get_message(SOURCE_TELEGRAM, "main", chat_id, 950))
        cursor = self.store.get_capture_cursor(SOURCE_TELEGRAM, "main", chat_id, 0)
        self.assertIsNotNone(cursor)
        assert cursor is not None
        self.assertEqual(cursor["last_message_id"], 950)
        chat_row = self.store._conn.execute(
            "SELECT title FROM chats WHERE source = ? AND account_id = ? AND chat_id = ?",
            (SOURCE_TELEGRAM, "main", chat_id),
        ).fetchone()
        self.assertIsNotNone(chat_row)
        user_row = self.store._conn.execute(
            "SELECT display_name FROM users WHERE source = ? AND account_id = ? AND user_id = ?",
            (SOURCE_TELEGRAM, "main", 7),
        ).fetchone()
        self.assertIsNotNone(user_row)
        jobs = [
            j
            for j in self.store.list_media_download_jobs(account_id="main")
            if j["chat_id"] == chat_id and j["message_id"] == 950
        ]
        self.assertEqual(len(jobs), 1)
