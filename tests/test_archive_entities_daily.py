from __future__ import annotations

import json
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from tele_mess_core.archive import ArchiveStore
from tele_mess_core.archive.migrations import MIGRATIONS, apply_migrations
from tele_mess_core.archive.store import SCHEMA_VERSION
from tele_mess_core.models import (
    AccountAuthRecord,
    AccountRecord,
    BackupPolicyRecord,
    CaptureCursorRecord,
    ChatRecord,
    DailyMessagePointRecord,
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


class ArchiveEntitiesDailyTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ArchiveStore(Path(self.tmp.name) / "archive.db")
        self.store.initialize()

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def test_daily_summary_delivery_round_trip(self) -> None:
        self.assertIsNone(self.store.get_daily_summary_delivery())
        saved = self.store.set_daily_summary_delivery(
            DailySummaryDeliveryRecord(
                enabled=True,
                account_id="main",
                origin_id=-1001,
                topic_id=42,
                updated_at="2026-07-10T00:00:00+00:00",
            )
        )

        self.assertTrue(saved["enabled"])
        self.assertEqual(saved["account_id"], "main")
        self.assertEqual(saved["origin_id"], -1001)
        self.assertEqual(saved["topic_id"], 42)

    def test_effective_backup_policy_precedence_archived_self_parent_none(self) -> None:
        self.store.upsert_origin(
            OriginRecord(SOURCE_TELEGRAM, "main", -5001, "group", title="Forum", is_forum=True)
        )
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", -5001, enabled=True, download_media=True, tags="parent-tag")
        )
        for topic_id, title in ((10, "Inherited"), (11, "Disabled"), (12, "Archived")):
            self.store.upsert_origin(
                OriginRecord(SOURCE_TELEGRAM, "main", -5001, "topic", topic_id=topic_id, parent_origin_id=-5001, title=title)
            )
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", -5001, topic_id=11, enabled=False, tags="off-tag")
        )
        self.store.archive_origin(SOURCE_TELEGRAM, "main", -5001, topic_id=12, archived=True)

        items = {
            item["topic_id"]: item
            for item in self.store.list_origins(account_id="main", include_archived=True)
            if item["origin_id"] == -5001
        }
        self.assertEqual(items[0]["policy_source"], "self")
        self.assertTrue(items[0]["effective_backup_policy"]["enabled"])
        self.assertIsNone(items[10]["backup_policy"])
        self.assertEqual(items[10]["policy_source"], "parent")
        self.assertTrue(items[10]["effective_backup_policy"]["enabled"])
        self.assertEqual(items[10]["effective_backup_policy"]["tags"], "parent-tag")
        self.assertEqual(items[11]["policy_source"], "self")
        self.assertFalse(items[11]["effective_backup_policy"]["enabled"])
        self.assertEqual(items[12]["policy_source"], "archived")
        self.assertFalse(items[12]["effective_backup_policy"]["enabled"])

        # Unknown topic under active parent inherits parent; unknown origin without policy resolves to none.
        unknown_topic, unknown_source = self.store.resolve_effective_backup_policy_with_source(
            SOURCE_TELEGRAM, "main", -5001, topic_id=999
        )
        self.assertEqual(unknown_source, "parent")
        self.assertTrue(unknown_topic["enabled"])
        unwatched, unwatched_source = self.store.resolve_effective_backup_policy_with_source(
            SOURCE_TELEGRAM, "main", -5999, topic_id=0
        )
        self.assertEqual(unwatched_source, "none")
        self.assertFalse(unwatched["enabled"])

        # Archiving the parent overrides even a child topic that has its own enabled=True policy.
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", -5001, topic_id=10, enabled=True, tags="child-on")
        )
        self.store.archive_origin(SOURCE_TELEGRAM, "main", -5001, topic_id=0, archived=True)
        archived_child, archived_source = self.store.resolve_effective_backup_policy_with_source(
            SOURCE_TELEGRAM, "main", -5001, topic_id=10
        )
        self.assertEqual(archived_source, "archived")
        self.assertFalse(archived_child["enabled"])

    def test_management_objects_cover_account_origin_policy_and_participants(self) -> None:
        self.store.upsert_account(AccountRecord(source=SOURCE_TELEGRAM, account_id="main", display_name="Main"))
        self.store.upsert_account_auth(
            AccountAuthRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                auth_state="needs_login",
                session_name="main",
                session_dir="/tmp/sessions",
            )
        )
        self.store.upsert_origin(
            OriginRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                origin_type="group",
                title="Source Group",
                is_forum=True,
                last_message_at="2026-01-01T00:00:00+00:00",
            )
        )
        self.store.upsert_origin(
            OriginRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                topic_id=42,
                origin_type="topic",
                parent_origin_id=-1001,
                title="Important Topic",
            )
        )
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                topic_id=42,
                enabled=True,
                capture_text=True,
                capture_media_metadata=True,
                download_media=False,
                tags="ops,important",
            )
        )
        self.store.upsert_participant(
            ParticipantRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                user_id=7,
                username="alice",
                display_name="Alice",
                role="member",
            )
        )

        accounts = self.store.list_management_accounts()
        self.assertEqual(accounts[0]["auth_state"], "needs_login")
        self.assertEqual(accounts[0]["session_name"], "main")

        origins = self.store.list_origins(account_id="main")
        self.assertEqual({origin["origin_type"] for origin in origins}, {"group", "topic"})
        group = next(origin for origin in origins if origin["topic_id"] == 0)
        self.assertEqual(group["last_message_at"], "2026-01-01T00:00:00+00:00")
        self.assertFalse(group["important"])
        topic = next(origin for origin in origins if origin["topic_id"] == 42)
        self.assertTrue(topic["backup_policy"]["enabled"])
        self.assertTrue(topic["backup_policy"]["capture_media_metadata"])
        self.assertFalse(topic["backup_policy"]["download_media"])
        self.assertFalse(topic["backup_policy"]["download_stickers"])
        self.assertEqual(topic["backup_policy"]["tags"], "ops,important")

        self.store.set_origin_important(SOURCE_TELEGRAM, "main", -1001, 42, True)
        self.store.upsert_origin(
            OriginRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                topic_id=42,
                origin_type="topic",
                parent_origin_id=-1001,
                title="Important Topic",
            )
        )
        topic = next(origin for origin in self.store.list_origins(account_id="main") if origin["topic_id"] == 42)
        self.assertTrue(topic["important"])

        self.store.upsert_capture_cursor(
            CaptureCursorRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                last_message_id=20,
                last_message_at="2026-01-02T00:00:00+00:00",
            )
        )
        origins = self.store.list_origins(account_id="main")
        group = next(origin for origin in origins if origin["topic_id"] == 0)
        self.assertEqual(group["last_message_at"], "2026-01-02T00:00:00+00:00")

        changed = self.store.archive_origin(SOURCE_TELEGRAM, "main", -1001, archived=True)
        self.assertGreaterEqual(changed, 2)
        self.assertEqual(self.store.list_origins(account_id="main"), [])
        archived_origins = self.store.list_origins(account_id="main", include_archived=True)
        self.assertEqual(len(archived_origins), 2)
        self.assertTrue(all(origin["archived_at"] for origin in archived_origins))
        archived_topic = next(origin for origin in archived_origins if origin["topic_id"] == 42)
        self.assertFalse(archived_topic["backup_policy"]["enabled"])

        self.store.archive_origin(SOURCE_TELEGRAM, "main", -1001, archived=False)
        self.assertEqual(len(self.store.list_origins(account_id="main")), 2)

        participants = self.store.list_participants(account_id="main", origin_id=-1001)
        self.assertEqual(participants[0]["username"], "alice")
        self.assertFalse(participants[0]["is_bot"])

    def test_topic_inherits_archived_parent_state(self) -> None:
        self.store.upsert_origin(
            OriginRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                origin_type="group",
                title="Archived Forum",
                is_forum=True,
            )
        )
        self.store.archive_origin(SOURCE_TELEGRAM, "main", -1001, archived=True)

        self.store.upsert_origin(
            OriginRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                topic_id=42,
                origin_type="topic",
                parent_origin_id=-1001,
                title="Late Topic",
            )
        )

        self.assertEqual(self.store.list_origins(account_id="main"), [])
        archived = self.store.list_origins(account_id="main", include_archived=True)
        topic = next(origin for origin in archived if origin["topic_id"] == 42)
        self.assertTrue(topic["archived_at"])

    def test_backup_policy_and_capture_cursor_are_queryable(self) -> None:
        self.store.upsert_origin(
            OriginRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                origin_type="group",
                title="Cursor Chat",
            )
        )
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                enabled=True,
                capture_text=False,
                capture_media_metadata=False,
                download_media=False,
                tags="alpha,beta",
            )
        )
        policy = self.store.get_backup_policy(SOURCE_TELEGRAM, "main", -1001)
        self.assertIsNotNone(policy)
        assert policy is not None
        self.assertFalse(policy["capture_text"])
        self.assertFalse(policy["capture_media_metadata"])
        self.assertFalse(policy["download_stickers"])
        self.assertEqual(policy["tags"], "alpha,beta")

        self.store.upsert_capture_cursor(
            CaptureCursorRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                last_message_id=10,
                last_message_at="2026-01-01T00:00:00+00:00",
            )
        )
        self.store.upsert_capture_cursor(
            CaptureCursorRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                last_message_id=5,
                last_message_at="2026-01-01T00:00:01+00:00",
            )
        )
        cursor = self.store.get_capture_cursor(SOURCE_TELEGRAM, "main", -1001)
        self.assertIsNotNone(cursor)
        assert cursor is not None
        self.assertEqual(cursor["last_message_id"], 10)
        self.assertEqual(cursor["observed_max_message_id"], 10)
        self.assertEqual(cursor["history_scanned_through_id"], 0)
        self.assertEqual(cursor["last_message_at"], "2026-01-01T00:00:01+00:00")
        listed_cursor = self.store.list_capture_cursors(account_id="main")[0]
        self.assertEqual(listed_cursor["origin_id"], -1001)
        self.assertEqual(listed_cursor["origin_title"], "Cursor Chat")

    def test_capture_cursor_watermarks_and_backfill_metadata_merge_monotonically(self) -> None:
        self.store.upsert_capture_cursor(
            CaptureCursorRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                last_message_id=10,
                history_scanned_through_id=7,
                last_message_at="2026-01-02T00:00:00+00:00",
                last_backfill_at="2026-01-03T00:00:00+00:00",
                backfill_head_message_id=15,
                backfill_status="running",
                backfill_error="temporary failure",
                backfill_count=3,
                raw_json='{"phase":"initial"}',
            )
        )

        self.store.upsert_capture_cursor(
            CaptureCursorRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                observed_max_message_id=12,
                last_message_at="2026-01-01T00:00:00+00:00",
            )
        )
        cursor = self.store.get_capture_cursor(SOURCE_TELEGRAM, "main", -1001)
        assert cursor is not None
        self.assertEqual(cursor["last_message_id"], 12)
        self.assertEqual(cursor["observed_max_message_id"], 12)
        self.assertEqual(cursor["history_scanned_through_id"], 7)
        self.assertEqual(cursor["last_message_at"], "2026-01-02T00:00:00+00:00")
        self.assertEqual(cursor["last_backfill_at"], "2026-01-03T00:00:00+00:00")
        self.assertEqual(cursor["backfill_head_message_id"], 15)
        self.assertEqual(cursor["backfill_status"], "running")
        self.assertEqual(cursor["backfill_error"], "temporary failure")
        self.assertEqual(cursor["backfill_count"], 3)
        self.assertEqual(cursor["raw_json"], {"phase": "initial"})

        self.store.upsert_capture_cursor(
            CaptureCursorRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                history_scanned_through_id=9,
                observed_max_message_id=8,
                last_message_at="2026-01-04T00:00:00+00:00",
                last_backfill_at="2026-01-02T00:00:00+00:00",
                backfill_head_message_id=14,
                backfill_status="completed",
                backfill_error="",
                backfill_count=5,
            )
        )
        listed = self.store.list_capture_cursors(account_id="main")[0]
        self.assertEqual(listed["last_message_id"], 12)
        self.assertEqual(listed["observed_max_message_id"], 12)
        self.assertEqual(listed["history_scanned_through_id"], 9)
        self.assertEqual(listed["last_message_at"], "2026-01-04T00:00:00+00:00")
        self.assertEqual(listed["last_backfill_at"], "2026-01-03T00:00:00+00:00")
        self.assertEqual(listed["backfill_head_message_id"], 15)
        self.assertEqual(listed["backfill_status"], "completed")
        self.assertEqual(listed["backfill_error"], "")
        self.assertEqual(listed["backfill_count"], 5)
        self.assertEqual(listed["raw_json"], {"phase": "initial"})

    def test_media_files_include_chat_title(self) -> None:
        now = utc_now_iso()
        self.store.upsert_chat(ChatRecord(source=SOURCE_TELEGRAM, account_id="main", chat_id=-1002, title="Media Chat"))
        self.store.upsert_media_file(
            MediaFileRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-1002,
                message_id=22,
                file_path="/tmp/media.bin",
                media_kind="photo",
                downloaded_at=now,
            )
        )

        files = self.store.list_media_files(account_id="main")

        self.assertEqual(files[0]["chat_title"], "Media Chat")

    def test_media_file_filters_apply_before_limit(self) -> None:
        self.store.upsert_media_file(
            MediaFileRecord(
                source=SOURCE_TELEGRAM,
                account_id="default",
                chat_id=-1002,
                message_id=9000,
                file_path="/archive/Needle_Report.MD",
                media_kind="MessageMediaDocument",
                mime_type="application/octet-stream",
                downloaded_at="2020-01-01T00:00:00+00:00",
            )
        )
        for message_id in range(1, 502):
            self.store.upsert_media_file(
                MediaFileRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="default",
                    chat_id=-1002,
                    message_id=message_id,
                    file_path=f"/archive/filler-{message_id}.bin",
                    media_kind="MessageMediaDocument",
                    downloaded_at="2026-08-08T00:00:00+00:00",
                )
            )

        unfiltered = self.store.list_media_files(limit=500)
        filtered = self.store.list_media_files(
            filename_query="needle_report",
            media_type="text",
            file_extension=".MD",
            limit=500,
        )

        self.assertNotIn(9000, {item["message_id"] for item in unfiltered})
        self.assertEqual([item["message_id"] for item in filtered], [9000])
        self.assertEqual(filtered[0]["filename"], "Needle_Report.MD")
        self.assertEqual(filtered[0]["file_extension"], "md")
        self.assertEqual(filtered[0]["media_type"], "text")

    def test_media_filename_filter_is_basename_only_casefolded_and_literal(self) -> None:
        now = utc_now_iso()
        for message_id, file_path in (
            (1, "/Report_Directory/plain.txt"),
            (2, "/archive/Literal%_Name.txt"),
            (3, "/archive/literalXXname.txt"),
        ):
            self.store.upsert_media_file(
                MediaFileRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="default",
                    chat_id=-1002,
                    message_id=message_id,
                    file_path=file_path,
                    downloaded_at=now,
                )
            )

        self.assertEqual(self.store.list_media_files(filename_query="report"), [])
        matches = self.store.list_media_files(filename_query="%_n")
        self.assertEqual([item["message_id"] for item in matches], [2])

    def test_media_type_classification_and_filters_cover_all_normalized_types(self) -> None:
        now = utc_now_iso()
        cases = (
            (1, "/archive/photo.JPG", "MessageMediaDocument", None, "image"),
            (2, "/archive/movie.ts", "MessageMediaDocument", "video/mp2t", "video"),
            (3, "/archive/notes.JSON", "MessageMediaDocument", "application/octet-stream", "text"),
            (4, "/archive/voice.bin", "MessageMediaDocument", "audio/ogg", "audio"),
            (5, "/archive/report.pdf", "MessageMediaDocument", None, "document"),
            (6, "/archive/payload.bin", None, "application/octet-stream", "other"),
            (7, "/archive/source.ts", "MessageMediaDocument", "application/octet-stream", "text"),
            (8, "/archive/container.ogv", "MessageMediaDocument", "application/ogg", "video"),
            (9, "/archive/container.oga", "MessageMediaDocument", "application/ogg", "audio"),
        )
        for message_id, file_path, media_kind, mime_type, _ in cases:
            self.store.upsert_media_file(
                MediaFileRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="default",
                    chat_id=-1002,
                    message_id=message_id,
                    file_path=file_path,
                    media_kind=media_kind,
                    mime_type=mime_type,
                    downloaded_at=now,
                )
            )

        items = {item["message_id"]: item for item in self.store.list_media_files()}
        for message_id, _, _, _, expected_type in cases:
            self.assertEqual(items[message_id]["media_type"], expected_type)
            filtered_ids = {
                item["message_id"] for item in self.store.list_media_files(media_type=expected_type)
            }
            self.assertIn(message_id, filtered_ids)

        with self.assertRaisesRegex(ValueError, "media_type must be one of"):
            self.store.list_media_files(media_type="archive")
        with self.assertRaisesRegex(ValueError, "file_extension must be one extension"):
            self.store.list_media_files(file_extension="..md")

    def test_media_filters_combine_with_identity_filters(self) -> None:
        now = utc_now_iso()
        for account_id, chat_id, message_id in (
            ("main", -1002, 22),
            ("other", -1002, 22),
            ("main", -1003, 22),
            ("main", -1002, 23),
        ):
            self.store.upsert_media_file(
                MediaFileRecord(
                    source=SOURCE_TELEGRAM,
                    account_id=account_id,
                    chat_id=chat_id,
                    message_id=message_id,
                    file_path=f"/archive/report-{account_id}-{chat_id}-{message_id}.md",
                    media_kind="MessageMediaDocument",
                    downloaded_at=now,
                )
            )

        matches = self.store.list_media_files(
            account_id="main",
            chat_id=-1002,
            message_id=22,
            filename_query="REPORT",
            media_type="text",
            file_extension="MD",
        )

        self.assertEqual(len(matches), 1)
        self.assertEqual(matches[0]["account_id"], "main")
        self.assertEqual(matches[0]["chat_id"], -1002)
        self.assertEqual(matches[0]["message_id"], 22)

    def test_media_files_can_be_grouped_by_message(self) -> None:
        now = utc_now_iso()
        self.store.upsert_media_file(
            MediaFileRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-1002,
                message_id=22,
                file_path="/tmp/media.bin",
                media_kind="document",
                downloaded_at=now,
            )
        )

        grouped = self.store.list_media_files_for_messages(
            [{"source": SOURCE_TELEGRAM, "account_id": "main", "chat_id": -1002, "message_id": 22}]
        )

        self.assertEqual(len(grouped[(SOURCE_TELEGRAM, "main", -1002, 22)]), 1)
        self.assertEqual(grouped[(SOURCE_TELEGRAM, "main", -1002, 22)][0]["file_path"], "/tmp/media.bin")

    def test_media_files_grouping_handles_large_message_batches(self) -> None:
        now = utc_now_iso()
        for message_id in (1, 500, 1100):
            self.store.upsert_media_file(
                MediaFileRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=-1002,
                    message_id=message_id,
                    file_path=f"/tmp/media-{message_id}.bin",
                    media_kind="document",
                    downloaded_at=now,
                )
            )

        grouped = self.store.list_media_files_for_messages(
            [
                {"source": SOURCE_TELEGRAM, "account_id": "main", "chat_id": -1002, "message_id": message_id}
                for message_id in range(1, 1101)
            ]
        )

        self.assertEqual(grouped[(SOURCE_TELEGRAM, "main", -1002, 1)][0]["file_path"], "/tmp/media-1.bin")
        self.assertEqual(grouped[(SOURCE_TELEGRAM, "main", -1002, 500)][0]["file_path"], "/tmp/media-500.bin")
        self.assertEqual(grouped[(SOURCE_TELEGRAM, "main", -1002, 1100)][0]["file_path"], "/tmp/media-1100.bin")

    def test_operation_events_are_queryable_and_counted_in_state(self) -> None:
        now = utc_now_iso()
        self.store.upsert_chat(ChatRecord(source=SOURCE_TELEGRAM, account_id="main", chat_id=-1001, title="Error Chat"))
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-1001,
                message_id=10,
                sent_at=now,
                ingested_at=now,
                text="failed media message",
            ),
            event_type="new",
        )
        self.store.add_operation_event(
            OperationEventRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                operation="media_download",
                status="failed",
                subject_type="message",
                subject_id="-1001/10",
                error_code="media_download_failed",
                message="network down",
            )
        )

        events = self.store.list_operation_events(account_id="main", status="failed")
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["operation"], "media_download")
        self.assertEqual(events[0]["error_code"], "media_download_failed")
        self.assertEqual(self.store.state()["operation_error_count"], 1)
        self.assertEqual(events[0]["subject_chat_title"], "Error Chat")
        self.assertEqual(events[0]["subject_message_id"], 10)
        self.assertEqual(events[0]["subject_text"], "failed media message")

        deleted = self.store.delete_operation_events([events[0]["id"]])

        self.assertEqual(deleted, 1)
        self.assertEqual(self.store.list_operation_events(account_id="main", status="failed"), [])
        self.assertEqual(self.store.state()["operation_error_count"], 0)

    def test_daily_summary_records_are_queryable_by_tags_and_flags(self) -> None:
        self.store.upsert_daily_summary_record(
            DailySummaryRecord(
                summary_id="sum_a",
                run_id="sum_a",
                package_run_id="pkg_a",
                date="2026-07-03",
                timezone="UTC",
                tags_json='["web3", "info"]',
                important=True,
                provider="disabled",
                title="Daily Summary 2026-07-03",
                content_md="# Daily Summary\n\nweb3 alpha",
                content_json='{"source":"test"}',
                summary_path="/tmp/summary.md",
                origin_count=1,
                group_count=1,
            )
        )
        self.store.upsert_daily_summary_record(
            DailySummaryRecord(
                summary_id="sum_a_group_ai",
                run_id="sum_a",
                package_run_id="pkg_a",
                date="2026-07-03",
                timezone="UTC",
                tags_json='["ai", "info"]',
                important=False,
                provider="disabled",
                title="Daily Summary 2026-07-03 - ai,info",
                content_md="# Daily Summary\n\nai alpha",
                content_json='{"source":"test","record_type":"tag_group"}',
                summary_path="/tmp/summary-ai.md",
                origin_count=1,
                group_count=1,
            )
        )

        listed = self.store.list_daily_summary_records(tags=["web3", "info"], important=True)

        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0]["summary_id"], "sum_a")
        self.assertEqual(listed[0]["tags"], ["web3", "info"])
        self.assertEqual(listed[0]["tags_csv"], "web3,info")
        self.assertNotIn("content_md", listed[0])
        self.assertIn("web3 alpha", listed[0]["content_preview"])

        fetched = self.store.get_daily_summary_record(run_id="sum_a")
        assert fetched is not None
        self.assertIn(fetched["content_md"], {"# Daily Summary\n\nweb3 alpha", "# Daily Summary\n\nai alpha"})
        self.assertEqual(fetched["run_id"], "sum_a")

        run_records = self.store.list_daily_summary_records(run_id="sum_a")
        self.assertEqual(len(run_records), 2)
        self.assertEqual(self.store.list_daily_summary_records(record_type="tag_group")[0]["summary_id"], "sum_a_group_ai")

        self.assertEqual(self.store.list_daily_summary_records(tags=["web3", "ai"]), [])

        changed = self.store.set_daily_summary_records_deleted(["sum_a", "sum_a_group_ai"], deleted=True)
        self.assertEqual(changed, 2)
        self.assertEqual(self.store.list_daily_summary_records(run_id="sum_a"), [])
        deleted_records = self.store.list_daily_summary_records(run_id="sum_a", deleted=True)
        self.assertEqual(len(deleted_records), 2)
        self.assertTrue(all(item["deleted"] for item in deleted_records))
        self.assertIsNone(self.store.get_daily_summary_record(summary_id="sum_a"))
        deleted_record = self.store.get_daily_summary_record(summary_id="sum_a", include_deleted=True)
        assert deleted_record is not None
        self.assertTrue(deleted_record["deleted"])

        restored = self.store.set_daily_summary_records_deleted(["sum_a"], deleted=False)
        self.assertEqual(restored, 1)
        self.assertEqual(len(self.store.list_daily_summary_records(run_id="sum_a")), 1)

    def test_daily_message_points_replace_and_filter_by_daily_origin_fields(self) -> None:
        self.store.upsert_daily_summary_run(
            DailySummaryRunRecord(
                run_id="sum_points",
                status="completed",
                package_run_id="pkg_points",
                date="2026-07-03",
                timezone="UTC",
            )
        )
        point_a = DailyMessagePointRecord(
            point_id="point_a",
            run_id="sum_points",
            package_run_id="pkg_points",
            date="2026-07-03",
            timezone="UTC",
            source=SOURCE_TELEGRAM,
            account_id="main",
            origin_id=-1001,
            topic_id=7,
            origin_title="Point Origin",
            message_id=42,
            occurred_at="2026-07-03T01:02:03+00:00",
            tags_json='["ai", "release"]',
            content="A high-value release point",
            telegram_deeplink="tg://privatepost?channel=1&post=42",
            permalink="https://t.me/c/1/42",
            importance_score=5,
            importance_reason="Actionable release",
            origin_important=True,
            source_refs_json='[{"message_id":42}]',
            provider="fake",
        )
        point_b = DailyMessagePointRecord(
            point_id="point_b",
            run_id="sum_points",
            package_run_id="pkg_points",
            date="2026-07-03",
            timezone="UTC",
            source=SOURCE_TELEGRAM,
            account_id="secondary",
            origin_id=-1001,
            occurred_at="2026-07-03T02:00:00+00:00",
            tags_json='["release"]',
            content="A lower-value point",
            importance_score=2,
            source_refs_json="[]",
            provider="fake",
        )

        summary_records = self.store.persist_daily_summary_batch(
            [
                DailySummaryRecord(
                    summary_id="sum_points--point-daily",
                    run_id="sum_points",
                    package_run_id="pkg_points",
                    date="2026-07-03",
                    timezone="UTC",
                    record_type="point_daily",
                    tags_json='["point"]',
                    content_md="# Point Daily",
                )
            ],
            message_points=[point_a, point_b],
        )

        self.assertEqual(summary_records[0]["record_type"], "point_daily")
        self.assertEqual(len(self.store.list_daily_message_points(run_id="sum_points")), 2)
        filtered = self.store.list_daily_message_points(
            date="2026-07-03",
            account_id="main",
            origin_id=-1001,
            topic_id=7,
            tags=["AI", "release"],
            importance_min=4,
            origin_important=True,
            q="high-value",
        )
        self.assertEqual([item["point_id"] for item in filtered], ["point_a"])
        self.assertEqual(filtered[0]["tags"], ["ai", "release"])
        self.assertEqual(filtered[0]["source_refs"], [{"message_id": 42}])
        self.assertEqual(filtered[0]["run_status"], "completed")
        self.assertTrue(filtered[0]["origin_important"])

        fetched = self.store.get_daily_message_point("point_a")
        assert fetched is not None
        self.assertEqual(fetched["telegram_deeplink"], "tg://privatepost?channel=1&post=42")

        point_a.content = "Updated release point"
        replaced = self.store.persist_daily_message_points("sum_points", [point_a])
        self.assertEqual(len(replaced), 1)
        self.assertEqual(self.store.list_daily_message_points(run_id="sum_points")[0]["content"], "Updated release point")
        self.assertIsNone(self.store.get_daily_message_point("point_b"))

        point_a.importance_score = 6
        with self.assertRaisesRegex(ValueError, "between 1 and 5"):
            self.store.persist_daily_message_points("sum_points", [point_a])

    def test_daily_message_points_hide_incomplete_runs_by_default(self) -> None:
        self.store.upsert_daily_summary_run(
            DailySummaryRunRecord(
                run_id="sum_failed_points",
                status="failed",
                package_run_id="pkg_failed_points",
                date="2026-07-03",
                timezone="UTC",
            )
        )
        self.store.persist_daily_message_points(
            "sum_failed_points",
            [
                DailyMessagePointRecord(
                    point_id="point_failed",
                    run_id="sum_failed_points",
                    package_run_id="pkg_failed_points",
                    date="2026-07-03",
                    timezone="UTC",
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    origin_id=-1001,
                    occurred_at="2026-07-03T01:00:00+00:00",
                    content="Partial point from a failed run",
                )
            ],
        )

        self.assertEqual(self.store.list_daily_message_points(run_id="sum_failed_points"), [])
        incomplete = self.store.list_daily_message_points(
            run_id="sum_failed_points",
            include_incomplete=True,
        )
        self.assertEqual([item["point_id"] for item in incomplete], ["point_failed"])
        self.assertEqual(incomplete[0]["run_status"], "failed")

        self.store.upsert_daily_summary_run(
            DailySummaryRunRecord(
                run_id="sum_canceled_job",
                status="completed",
                package_run_id="pkg_canceled_job",
                date="2026-07-03",
                timezone="UTC",
            )
        )
        self.store.insert_daily_summary_job(
            DailySummaryJobRecord(
                job_id="job_canceled_points",
                status="canceled",
                summary_run_id="sum_canceled_job",
            )
        )
        self.store.persist_daily_message_points(
            "sum_canceled_job",
            [
                DailyMessagePointRecord(
                    point_id="point_canceled_job",
                    run_id="sum_canceled_job",
                    package_run_id="pkg_canceled_job",
                    date="2026-07-03",
                    timezone="UTC",
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    origin_id=-1001,
                    occurred_at="2026-07-03T02:00:00+00:00",
                    content="Valid analysis from a canceled delivery-stage job",
                )
            ],
        )
        self.assertEqual(self.store.list_daily_message_points(run_id="sum_canceled_job"), [])
        canceled = self.store.list_daily_message_points(
            run_id="sum_canceled_job",
            include_incomplete=True,
        )
        self.assertEqual(canceled[0]["run_status"], "completed")
        self.assertEqual(canceled[0]["job_status"], "canceled")

    def test_daily_summary_jobs_track_progress_and_cancel_request(self) -> None:
        self.store.insert_daily_summary_job(
            DailySummaryJobRecord(
                job_id="job_a",
                status="running",
                date="2026-07-03",
                timezone="UTC",
                scope_json='{"tags":"web3"}',
                package_run_id="pkg_a",
                provider="disabled",
                progress_total=4,
                progress_current=1,
                progress_label="packaging",
                progress_json='{"stage":"package","current":1,"total":4}',
            )
        )

        job = self.store.get_daily_summary_job("job_a")
        assert job is not None
        self.assertEqual(job["progress"]["stage"], "package")
        self.assertEqual(job["scope"], {"tags": "web3"})

        canceled = self.store.request_daily_summary_job_cancel("job_a")
        assert canceled is not None
        self.assertEqual(canceled["status"], "cancel_requested")
        self.assertIsNotNone(canceled["cancel_requested_at"])

    def test_daily_summary_job_retry_is_not_claimed_before_retry_at(self) -> None:
        self.store.insert_daily_summary_job(
            DailySummaryJobRecord(
                job_id="job_retry",
                status="running",
                worker_id="worker_a",
                lease_until="2026-07-03T00:10:00+00:00",
                attempt=1,
                progress_label="failed provider",
                progress_json='{"stage":"summary"}',
                started_at="2026-07-03T00:00:00+00:00",
            )
        )

        scheduled = self.store.schedule_daily_summary_job_retry(
            "job_retry",
            "worker_a",
            1,
            retry_at="2026-07-03T00:20:00+00:00",
            max_retries=1,
            progress_label="retry scheduled",
            progress_json='{"phase":"retry_wait"}',
            error="fallback failed",
            now="2026-07-03T00:00:00+00:00",
        )

        self.assertTrue(scheduled)
        waiting = self.store.get_daily_summary_job("job_retry")
        assert waiting is not None
        self.assertEqual(waiting["status"], "queued")
        self.assertEqual(waiting["retry_count"], 1)
        self.assertEqual(waiting["retry_at"], "2026-07-03T00:20:00+00:00")
        self.assertIsNone(waiting["worker_id"])
        self.assertIsNone(waiting["lease_until"])
        self.assertIsNone(
            self.store.claim_daily_summary_job(
                "worker_b",
                now="2026-07-03T00:19:59+00:00",
                lease_until="2026-07-03T00:30:00+00:00",
            )
        )

        claimed = self.store.claim_daily_summary_job(
            "worker_b",
            now="2026-07-03T00:20:00+00:00",
            lease_until="2026-07-03T00:40:00+00:00",
        )

        assert claimed is not None
        self.assertEqual(claimed["status"], "running")
        self.assertEqual(claimed["worker_id"], "worker_b")
        self.assertEqual(claimed["attempt"], 2)
        self.assertEqual(claimed["retry_count"], 1)
        self.assertIsNone(claimed["retry_at"])

    def test_retry_schedule_does_not_overwrite_cancel_request(self) -> None:
        self.store.insert_daily_summary_job(
            DailySummaryJobRecord(
                job_id="job_retry_cancel",
                status="running",
                worker_id="worker_a",
                attempt=1,
                progress_label="running",
                progress_json='{"stage":"summary"}',
            )
        )
        requested = self.store.request_daily_summary_job_cancel("job_retry_cancel")
        assert requested is not None
        self.assertEqual(requested["status"], "cancel_requested")

        scheduled = self.store.schedule_daily_summary_job_retry(
            "job_retry_cancel",
            "worker_a",
            1,
            retry_at="2026-07-03T00:20:00+00:00",
            max_retries=1,
            progress_label="retry scheduled",
            progress_json='{"phase":"retry_wait"}',
            error="fallback failed",
            now="2026-07-03T00:00:00+00:00",
        )

        self.assertFalse(scheduled)
        current = self.store.get_daily_summary_job("job_retry_cancel")
        assert current is not None
        self.assertEqual(current["status"], "cancel_requested")
        self.assertEqual(current["retry_count"], 0)
        self.assertIsNone(current["retry_at"])


if __name__ == "__main__":
    unittest.main()
