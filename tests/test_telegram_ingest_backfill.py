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


class TelegramIngestBackfillTest(_TelegramIngestTestBase):
    async def test_backfill_failure_records_operation_and_continues(self) -> None:
        for chat_id in (-1008, -1009):
            self.store.set_backup_policy(
                BackupPolicyRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    origin_id=chat_id,
                    enabled=True,
                )
            )
        self.service.backfill = BackfillConfig(enabled=True, initial_limit=100, catch_up_limit=100)
        self.service.client = FakeBackfillClient(
            {
                -1008: RuntimeError("private history"),
                -1009: [FakeMessage(21, -1009, text="still captured")],
            }
        )

        await self.service._backfill_capture_targets(self.service._capture_targets())

        self.assertEqual(self.store.state()["message_count"], 1)
        self.assertEqual(self.store.list_latest_messages()["items"][0]["text"], "still captured")
        events = self.store.list_operation_events(account_id="main", status="failed")
        self.assertEqual(events[0]["operation"], "backfill")
        self.assertEqual(events[0]["subject_id"], "-1008")

    async def test_backfill_retry_respects_flood_wait_and_skips_permanent_access_error(self) -> None:
        for chat_id in (-1023, -1024):
            self.store.set_backup_policy(
                BackupPolicyRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    origin_id=chat_id,
                    enabled=True,
                )
            )
        targets = self.service._capture_targets()
        self.service.client = FakeBackfillClient(
            {
                -1023: FloodWaitError(30),
                -1024: ChannelPrivateError("private channel"),
            }
        )

        failed_targets = await self.service._backfill_capture_targets(targets)

        self.assertEqual(failed_targets, [CaptureTarget(-1023, 0)])
        self.assertEqual(self.service._backfill_retry_wait_seconds, 30.0)

    async def test_topic_backfill_uses_topic_policy_target(self) -> None:
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1012,
                topic_id=77,
                enabled=True,
            )
        )
        self.service.backfill = BackfillConfig(enabled=True, initial_limit=100, catch_up_limit=100)
        self.service.client = FakeBackfillClient(
            {-1012: [FakeMessage(22, -1012, text="topic backfill", reply_to=SimpleNamespace(reply_to_top_id=77))]}
        )

        await self.service._backfill_capture_targets(self.service._capture_targets())

        self.assertEqual(self.store.list_latest_messages()["items"][0]["text"], "topic backfill")
        self.assertEqual(self.service.client.calls[0][0], -1012)
        self.assertEqual(self.service.client.calls[0][1]["reply_to"], 77)

    async def test_live_high_watermarks_do_not_skip_offline_history_for_multiple_targets(self) -> None:
        histories = {
            -1013: [FakeMessage(message_id, -1013) for message_id in (1, 2, 3, 50)],
            -1014: [FakeMessage(message_id, -1014) for message_id in (11, 12, 13, 80)],
        }
        for chat_id in histories:
            self.store.set_backup_policy(
                BackupPolicyRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    origin_id=chat_id,
                    enabled=True,
                )
            )
        self.service.backfill = BackfillConfig(enabled=True, initial_limit=100, catch_up_limit=2)
        self.service.client = FakePagedBackfillClient(histories)

        # Event handlers are registered before startup backfill. A live event can
        # therefore advance the ingestion high-water mark for every target first.
        await self.service._store_message(histories[-1013][-1], event_type="new")
        await self.service._store_message(histories[-1014][-1], event_type="new")

        await self.service._backfill_capture_targets(self.service._capture_targets())

        stored = self.store.list_messages_after(after_event_seq=0, limit=100)["items"]
        ids_by_chat = {
            chat_id: {int(item["message_id"]) for item in stored if int(item["chat_id"]) == chat_id}
            for chat_id in histories
        }
        self.assertEqual(ids_by_chat[-1013], {1, 2, 3, 50})
        self.assertEqual(ids_by_chat[-1014], {11, 12, 13, 80})

    async def test_v18_migration_rescans_recent_window_for_legacy_cursor_gaps(self) -> None:
        chat_id = -1017
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=chat_id,
                enabled=True,
            )
        )
        self.store.upsert_capture_cursor(
            CaptureCursorRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=chat_id,
                last_message_id=2,
                observed_max_message_id=2,
                history_scanned_through_id=0,
                last_backfill_at="2026-07-18T00:00:00+00:00",
                backfill_status="migration_rescan",
            )
        )
        history = [FakeMessage(message_id, chat_id) for message_id in range(1, 11)]
        self.service.backfill = BackfillConfig(enabled=True, initial_limit=2, catch_up_limit=2)
        self.service.client = FakePagedBackfillClient({chat_id: history})

        await self.service._backfill_capture_targets(self.service._capture_targets())

        stored = self.store.list_messages_after(after_event_seq=0, limit=100)["items"]
        self.assertEqual({int(item["message_id"]) for item in stored}, set(range(1, 11)))
        cursor = self.store.get_capture_cursor(SOURCE_TELEGRAM, "main", chat_id)
        assert cursor is not None
        self.assertEqual(cursor["history_scanned_through_id"], 10)
        self.assertEqual(cursor["backfill_status"], "completed")
        self.assertEqual(cursor["backfill_error"], "")

    async def test_migration_rescan_marker_survives_failure_and_restart(self) -> None:
        chat_id = -1018
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=chat_id,
                enabled=True,
            )
        )
        self.store.upsert_capture_cursor(
            CaptureCursorRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=chat_id,
                last_message_id=50,
                observed_max_message_id=50,
                history_scanned_through_id=0,
                last_backfill_at="2026-07-18T00:00:00+00:00",
                backfill_status="migration_rescan_running",
            )
        )
        history = [FakeMessage(message_id, chat_id) for message_id in (47, 48, 49, 50)]
        client = FakePagedBackfillClient({chat_id: history})
        client.fail_next_get_messages[chat_id] = 1
        self.service.backfill = BackfillConfig(enabled=True, initial_limit=100, catch_up_limit=2)
        self.service.client = client
        targets = self.service._capture_targets()

        failed_targets = await self.service._backfill_capture_targets(targets)

        self.assertEqual(failed_targets, targets)
        cursor = self.store.get_capture_cursor(SOURCE_TELEGRAM, "main", chat_id)
        assert cursor is not None
        self.assertEqual(cursor["backfill_status"], "migration_rescan_failed")

        await self.service._backfill_capture_targets(targets)

        stored = self.store.list_messages_after(after_event_seq=0, limit=100)["items"]
        self.assertEqual({int(item["message_id"]) for item in stored}, {47, 48, 49, 50})
        cursor = self.store.get_capture_cursor(SOURCE_TELEGRAM, "main", chat_id)
        assert cursor is not None
        self.assertEqual(cursor["backfill_status"], "completed")

    async def test_migration_rescan_keeps_marker_after_completed_page(self) -> None:
        chat_id = -1021
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=chat_id,
                enabled=True,
            )
        )
        self.store.upsert_capture_cursor(
            CaptureCursorRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=chat_id,
                last_message_id=6,
                observed_max_message_id=6,
                history_scanned_through_id=0,
                last_backfill_at="2026-07-18T00:00:00+00:00",
                backfill_status="migration_rescan",
            )
        )
        client = FakePagedBackfillClient(
            {chat_id: [FakeMessage(message_id, chat_id) for message_id in range(1, 7)]}
        )
        client.fail_on_reverse_call[chat_id] = 2
        self.service.backfill = BackfillConfig(enabled=True, initial_limit=1, catch_up_limit=2)
        self.service.client = client
        targets = self.service._capture_targets()

        await self.service._backfill_capture_targets(targets)

        cursor = self.store.get_capture_cursor(SOURCE_TELEGRAM, "main", chat_id)
        assert cursor is not None
        self.assertEqual(cursor["history_scanned_through_id"], 2)
        self.assertEqual(cursor["backfill_status"], "migration_rescan_failed")

        await self.service._backfill_capture_targets(targets)

        stored = self.store.list_messages_after(after_event_seq=0, limit=100)["items"]
        self.assertEqual({int(item["message_id"]) for item in stored}, set(range(1, 7)))
        cursor = self.store.get_capture_cursor(SOURCE_TELEGRAM, "main", chat_id)
        assert cursor is not None
        self.assertEqual(cursor["backfill_status"], "completed")

    async def test_catch_up_limit_is_page_size_and_stops_at_fixed_head(self) -> None:
        chat_id = -1015
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=chat_id,
                enabled=True,
            )
        )
        client = FakePagedBackfillClient(
            {chat_id: [FakeMessage(message_id, chat_id) for message_id in (1, 2)]}
        )
        self.service.backfill = BackfillConfig(enabled=True, initial_limit=100, catch_up_limit=2)
        self.service.client = client
        targets = self.service._capture_targets()
        await self.service._backfill_capture_targets(targets)

        client.histories[chat_id].extend(FakeMessage(message_id, chat_id) for message_id in range(3, 9))
        client.calls.clear()
        client.head_calls.clear()
        client.append_after_next_reverse_page[chat_id] = FakeMessage(9, chat_id)

        await self.service._backfill_capture_targets(targets)

        stored = self.store.list_messages_after(after_event_seq=0, limit=100)["items"]
        self.assertEqual(
            {int(item["message_id"]) for item in stored if int(item["chat_id"]) == chat_id},
            set(range(1, 9)),
        )
        catch_up_pages = [
            kwargs
            for called_chat_id, kwargs in client.calls
            if called_chat_id == chat_id and kwargs.get("reverse") and kwargs.get("limit") == 2
        ]
        self.assertGreaterEqual(len(catch_up_pages), 3)
        self.assertTrue(all(int(page["limit"]) == 2 for page in catch_up_pages))

        # Message 9 appeared after the fixed catch-up head. It belongs to the next
        # pass instead of extending this pass indefinitely.
        await self.service._backfill_capture_targets(targets)
        stored = self.store.list_messages_after(after_event_seq=0, limit=100)["items"]
        self.assertEqual(
            {int(item["message_id"]) for item in stored if int(item["chat_id"]) == chat_id},
            set(range(1, 10)),
        )

    async def test_unlimited_initial_backfill_still_uses_bounded_pages(self) -> None:
        chat_id = -1022
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=chat_id,
                enabled=True,
            )
        )
        client = FakePagedBackfillClient(
            {chat_id: [FakeMessage(message_id, chat_id) for message_id in range(1, 6)]}
        )
        self.service.backfill = BackfillConfig(enabled=True, initial_limit=0, catch_up_limit=2)
        self.service.client = client

        await self.service._backfill_capture_targets(self.service._capture_targets())

        stored = self.store.list_messages_after(after_event_seq=0, limit=100)["items"]
        self.assertEqual({int(item["message_id"]) for item in stored}, set(range(1, 6)))
        pages = [kwargs for _, kwargs in client.calls if kwargs.get("reverse")]
        self.assertGreaterEqual(len(pages), 3)
        self.assertTrue(all(kwargs.get("limit") == 2 for kwargs in pages))

    async def test_failed_catch_up_can_retry_without_losing_offline_range(self) -> None:
        chat_id = -1016
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=chat_id,
                enabled=True,
            )
        )
        history = [FakeMessage(message_id, chat_id) for message_id in (1, 2)]
        client = FakePagedBackfillClient({chat_id: history})
        self.service.backfill = BackfillConfig(enabled=True, initial_limit=100, catch_up_limit=10)
        self.service.client = client
        targets = self.service._capture_targets()
        await self.service._backfill_capture_targets(targets)

        client.histories[chat_id].extend(FakeMessage(message_id, chat_id) for message_id in range(3, 11))
        await self.service._store_message(client.histories[chat_id][-1], event_type="new")
        client.fail_next_reverse_pages[chat_id] = 1

        await self.service._backfill_capture_targets(targets)
        failed = self.store.list_operation_events(account_id="main", status="failed")
        self.assertEqual(failed[0]["operation"], "backfill")
        self.assertEqual(failed[0]["subject_id"], str(chat_id))

        await self.service._backfill_capture_targets(targets)

        stored = self.store.list_messages_after(after_event_seq=0, limit=100)["items"]
        self.assertEqual(
            {int(item["message_id"]) for item in stored if int(item["chat_id"]) == chat_id},
            set(range(1, 11)),
        )
        cursor = self.store.get_capture_cursor(SOURCE_TELEGRAM, "main", chat_id)
        self.assertIsNotNone(cursor)
        assert cursor is not None
        self.assertEqual(cursor["last_message_id"], 10)
        self.assertIsNotNone(cursor["last_backfill_at"])

    async def test_concurrent_refreshes_serialize_backfill_passes(self) -> None:
        chat_id = -1020
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=chat_id,
                enabled=True,
            )
        )
        client = BlockingPagedBackfillClient(
            {chat_id: [FakeMessage(message_id, chat_id) for message_id in (1, 2, 3)]}
        )
        self.service.client = client
        targets = self.service._capture_targets()

        first = asyncio.create_task(self.service._backfill_capture_targets(targets))
        await asyncio.wait_for(client.entered.wait(), timeout=1)
        second = asyncio.create_task(self.service._backfill_capture_targets(targets))
        await asyncio.sleep(0)

        self.assertEqual(client.max_active_gets, 1)
        client.release.set()
        await asyncio.gather(first, second)
        self.assertEqual(client.max_active_gets, 1)

    async def test_backfill_cursor_advances_immediately_and_worker_recovers_via_message_refresh(self) -> None:
        chat_id = -1096
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )
        stale_msg = FakeMessage(
            110,
            chat_id,
            text="photo with expiring ref",
            media=MessageMediaDocument(),
            fail_download_times=99,
        )
        fresh_msg = FakeMessage(110, chat_id, text="photo with fresh ref", media=MessageMediaDocument())

        class BackfillAndRefreshClient:
            def __init__(self) -> None:
                self.refresh_calls: list[tuple[int, int]] = []
                self.serve_fresh = False

            async def get_messages(self, cid: int, ids: int | None = None, **kwargs):
                if ids is not None:
                    self.refresh_calls.append((int(cid), int(ids)))
                    return fresh_msg if self.serve_fresh else stale_msg
                return [stale_msg]

            def iter_messages(self, cid: int, **kwargs):
                return FakeBackfillIterator(messages=[stale_msg])

        client = BackfillAndRefreshClient()
        self.service.client = client
        await self.service.refresh_capture_targets()

        # Backfill cursor completed immediately without blocking on media download.
        cursor = self.store.get_capture_cursor(SOURCE_TELEGRAM, "main", chat_id)
        self.assertIsNotNone(cursor)
        assert cursor is not None
        self.assertEqual(cursor["backfill_status"], "completed")
        self.assertEqual(cursor["history_scanned_through_id"], 110)
        self.assertEqual(self.store.state()["media_download_pending"], 1)

        # First worker attempt sees failing stale_msg, schedules retry.
        self.assertEqual(await self.service.process_pending_media_downloads(max_jobs=1), 1)
        self.assertEqual(self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=110), [])
        jobs = self.store.list_media_download_jobs(account_id="main")
        self.assertEqual(jobs[0]["status"], "retry")
        self.assertEqual(jobs[0]["attempts"], 1)

        # Next attempt refreshes via client.get_messages(chat_id, ids=110) and gets fresh_msg.
        client.serve_fresh = True
        self.assertEqual(await self.service.process_pending_media_downloads(max_jobs=1), 1)
        self.assertEqual(client.refresh_calls, [(chat_id, 110), (chat_id, 110)])
        files = self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=110)
        self.assertEqual(len(files), 1)
        self.assertTrue(Path(files[0]["file_path"]).exists())
        self.assertEqual(self.store.state()["media_download_pending"], 0)

    async def test_backfill_newer_edited_version_advances_media_job_target_instead_of_canceling(self) -> None:
        chat_id = -1084
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", chat_id, enabled=True, download_media=True)
        )

        class EditedMediaMessage(FakeMessage):
            def __init__(self, msg_id: int, *, payload: bytes, edit_dt: datetime) -> None:
                super().__init__(msg_id, chat_id, text="edited", media=MessageMediaDocument())
                self.edit_date = edit_dt
                self._payload = payload

            async def download_media(self, file: str) -> str:
                self.download_attempts += 1
                path = Path(file) / "doc.bin"
                path.write_bytes(self._payload)
                return str(path)

        v1 = EditedMediaMessage(330, payload=b"v1-old", edit_dt=datetime(2026, 4, 2, 11, 0, tzinfo=timezone.utc))
        v2 = EditedMediaMessage(330, payload=b"v2-backfill-new", edit_dt=datetime(2026, 4, 2, 12, 0, tzinfo=timezone.utc))

        self.assertTrue(await self.service._store_message(v1, event_type="edit"))
        # Backfill delivers a newer edited version before v1 is downloaded.
        self.assertTrue(await self.service._store_message(v2, event_type="backfill"))
        self.service.client = FakeMediaClient(v2)

        jobs = self.store.list_media_download_jobs(account_id="main")
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["target_edited_at"], "2026-04-02T12:00:00+00:00")

        await self.service.process_pending_media_downloads()
        finished = self.store.get_media_download_job(jobs[0]["job_id"])
        assert finished is not None
        self.assertEqual(finished["status"], "completed")
        files = self.store.list_media_files(account_id="main", chat_id=chat_id, message_id=330)
        self.assertEqual(len(files), 1)
        self.assertEqual(Path(files[0]["file_path"]).read_bytes(), b"v2-backfill-new")
