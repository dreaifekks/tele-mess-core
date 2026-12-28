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


class ArchiveStoreTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ArchiveStore(Path(self.tmp.name) / "archive.db")
        self.store.initialize()

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def test_message_upsert_and_sync_cursor(self) -> None:
        now = utc_now_iso()
        self.store.upsert_account(AccountRecord(source=SOURCE_TELEGRAM, account_id="main", display_name="Main"))
        self.store.upsert_chat(ChatRecord(source=SOURCE_TELEGRAM, chat_id=-1001, title="Source"))
        self.store.upsert_user(UserRecord(source=SOURCE_TELEGRAM, user_id=42, display_name="Alice"))
        seq = self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1001,
                message_id=10,
                sender_id=42,
                sender_name="Alice",
                sent_at=now,
                ingested_at=now,
                text="hello archive",
            ),
            event_type="new",
        )

        self.assertEqual(seq, 1)
        state = self.store.state()
        self.assertEqual(state["last_event_seq"], 1)
        self.assertEqual(state["message_count"], 1)

        events = self.store.list_events(after=0)
        self.assertEqual(events["next_cursor"], 1)
        self.assertEqual(events["items"][0]["event_type"], "new")

        messages = self.store.list_messages_after(after_event_seq=0)
        self.assertEqual(messages["items"][0]["text"], "hello archive")
        self.assertEqual(messages["items"][0]["event_seq"], 1)
        self.assertEqual(messages["items"][0]["chat_title"], "Source")
        accounts = self.store.list_accounts()
        self.assertEqual(accounts[0]["account_id"], "main")

    def test_stale_backfill_does_not_resurrect_deleted_message(self) -> None:
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1001,
                message_id=20,
                sent_at="2026-07-19T00:00:00+00:00",
                ingested_at="2026-07-19T00:00:01+00:00",
                text="before delete",
            ),
            event_type="new",
        )
        self.store.mark_deleted(
            SOURCE_TELEGRAM,
            -1001,
            [20],
            event_at="2026-07-19T00:00:03+00:00",
        )

        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1001,
                message_id=20,
                sent_at="2026-07-19T00:00:00+00:00",
                ingested_at="2026-07-19T00:00:04+00:00",
                text="stale history copy",
            ),
            event_type="backfill",
        )

        message = self.store.list_latest_messages(limit=1)["items"][0]
        self.assertEqual(message["deleted_at"], "2026-07-19T00:00:03+00:00")

    def test_stale_backfill_does_not_overwrite_newer_edit_or_reactions(self) -> None:
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1001,
                message_id=21,
                sent_at="2026-07-19T00:00:00+00:00",
                edited_at="2026-07-19T00:00:03+00:00",
                ingested_at="2026-07-19T00:00:03+00:00",
                text="new edited text",
                reactions_json='{"results":["ok"]}',
                raw_json='{"edit":"new"}',
            ),
            event_type="edit",
        )

        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1001,
                message_id=21,
                sent_at="2026-07-19T00:00:00+00:00",
                edited_at=None,
                ingested_at="2026-07-19T00:00:01+00:00",
                text="old history text",
                reactions_json=None,
                raw_json='{"edit":"old"}',
            ),
            event_type="backfill",
        )

        message = self.store.list_latest_messages(limit=1)["items"][0]
        self.assertEqual(message["text"], "new edited text")
        self.assertEqual(message["edited_at"], "2026-07-19T00:00:03+00:00")
        self.assertEqual(message["ingested_at"], "2026-07-19T00:00:03+00:00")
        self.assertEqual(message["reactions_json"], {"results": ["ok"]})
        self.assertEqual(message["raw_json"], {"edit": "new"})

    def test_stale_backfill_does_not_overwrite_raw_reaction_update(self) -> None:
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1001,
                message_id=22,
                sent_at="2026-07-19T00:00:00+00:00",
                ingested_at="2026-07-19T00:00:01+00:00",
                reactions_json='{"count":1}',
            ),
            event_type="new",
        )
        self.store.update_reactions(
            SOURCE_TELEGRAM,
            -1001,
            22,
            {"count": 2},
            event_at="2026-07-19T00:00:03+00:00",
        )

        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1001,
                message_id=22,
                sent_at="2026-07-19T00:00:00+00:00",
                ingested_at="2026-07-19T00:00:04+00:00",
                reactions_json='{"count":1}',
            ),
            event_type="backfill",
        )

        message = self.store.list_latest_messages(limit=1)["items"][0]
        self.assertEqual(message["reactions_json"], {"count": 2})

    def test_each_thread_uses_its_own_sqlite_connection(self) -> None:
        main_connection_id = id(self.store._conn)
        connection_ids: list[int] = []
        errors: list[BaseException] = []
        barrier = threading.Barrier(3)

        def write_account(account_id: str) -> None:
            try:
                barrier.wait()
                connection_ids.append(id(self.store._conn))
                self.store.upsert_account(
                    AccountRecord(source=SOURCE_TELEGRAM, account_id=account_id, display_name=account_id)
                )
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=write_account, args=(account_id,)) for account_id in ("one", "two")]
        for thread in threads:
            thread.start()
        barrier.wait()
        for thread in threads:
            thread.join(timeout=5)

        self.assertEqual(errors, [])
        self.assertEqual(len(set(connection_ids)), 2)
        self.assertNotIn(main_connection_id, connection_ids)
        self.assertEqual({item["account_id"] for item in self.store.list_accounts()}, {"one", "two"})

    def test_delete_skips_unarchived_message_without_creating_tombstone(self) -> None:
        seqs = self.store.mark_deleted(SOURCE_TELEGRAM, -1002, [99], event_at=utc_now_iso())
        self.assertEqual(seqs, [])
        self.assertFalse(self.store._conn.in_transaction)
        other = sqlite3.connect(str(self.store.database_path), isolation_level=None, timeout=0.1)
        try:
            other.execute("BEGIN IMMEDIATE")
            other.execute("ROLLBACK")
        finally:
            other.close()
        self.assertEqual(self.store.list_messages_after(after_event_seq=0)["items"], [])
        self.assertEqual(self.store.list_events(after=0)["items"], [])

        now = utc_now_iso()
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1002,
                message_id=100,
                sent_at=now,
                ingested_at=now,
                text="archived payload",
            ),
            event_type="new",
        )
        deleted_seqs = self.store.mark_deleted(SOURCE_TELEGRAM, -1002, [99, 100], event_at=now)
        self.assertEqual(len(deleted_seqs), 1)
        messages = self.store.list_latest_messages()["items"]
        self.assertEqual([item["message_id"] for item in messages], [100])
        self.assertIsNotNone(messages[0]["deleted_at"])

    def test_search_messages(self) -> None:
        now = utc_now_iso()
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1001,
                message_id=11,
                sent_at=now,
                ingested_at=now,
                text="indexed search payload",
            ),
            event_type="new",
        )
        results = self.store.search_messages("indexed")
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["message_id"], 11)

    def test_search_messages_treats_invalid_fts_syntax_as_literal_text(self) -> None:
        now = utc_now_iso()
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1001,
                message_id=12,
                sent_at=now,
                ingested_at=now,
                text='release-notes contain hello OR and a "quote"',
            ),
            event_type="new",
        )

        self.assertEqual(self.store.search_messages("release-notes")[0]["message_id"], 12)
        self.assertEqual(self.store.search_messages("hello OR")[0]["message_id"], 12)
        self.assertEqual(self.store.search_messages('"'), [])
        self.assertEqual(self.store.search_messages("*"), [])
        self.assertEqual(self.store.search_messages("\x00"), [])

    def test_upgrade_rebuilds_fts_index_when_virtual_table_was_missing(self) -> None:
        now = utc_now_iso()
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1001,
                message_id=13,
                sent_at=now,
                ingested_at=now,
                text="historical searchable payload",
            ),
            event_type="new",
        )
        self.assertEqual(len(self.store.search_messages("historical")), 1)
        with self.store._lock:
            self.store._conn.executescript(
                """
                DROP TRIGGER IF EXISTS messages_ai;
                DROP TRIGGER IF EXISTS messages_ad;
                DROP TRIGGER IF EXISTS messages_au;
                DROP TABLE message_fts;
                """
            )
            self.store.set_meta("schema_version", str(SCHEMA_VERSION - 1))
            self.store._conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION - 1}")
            self.store._conn.commit()

        self.store.initialize()

        self.assertEqual(self.store.search_messages("historical")[0]["message_id"], 13)

    def test_upgrade_that_failed_after_migrating_is_finished_on_next_open(self) -> None:
        now = utc_now_iso()
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1001,
                message_id=15,
                sent_at=now,
                ingested_at=now,
                text="interrupted upgrade payload",
            ),
            event_type="new",
        )
        with self.store._lock:
            self.store._conn.executescript(
                """
                DROP TRIGGER IF EXISTS messages_ai;
                DROP TRIGGER IF EXISTS messages_ad;
                DROP TRIGGER IF EXISTS messages_au;
                DROP TABLE message_fts;
                """
            )
            self.store.set_meta("schema_version", str(SCHEMA_VERSION - 1))
            self.store._conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION - 1}")
            self.store._conn.commit()

        with patch.object(ArchiveStore, "_rebuild_message_fts", side_effect=sqlite3.OperationalError("disk is full")):
            with self.assertRaises(sqlite3.OperationalError):
                self.store.initialize()
        self.store.initialize()

        self.assertEqual(self.store.search_messages("interrupted")[0]["message_id"], 15)

    def test_message_written_while_upgrade_replaces_triggers_is_indexed(self) -> None:
        with self.store._lock:
            self.store.set_meta("schema_version", str(SCHEMA_VERSION - 1))
            self.store._conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION - 1}")
            self.store._conn.commit()
        concurrent_write_failed = []

        def insert_message(connection: sqlite3.Connection) -> None:
            connection.execute(
                """
                INSERT INTO messages(source, account_id, chat_id, message_id, sent_at, ingested_at, text)
                VALUES ('telegram', 'default', -1001, 16, '2026-07-03T00:00:00+00:00',
                        '2026-07-03T00:00:00+00:00', 'written during upgrade')
                """
            )
            connection.commit()

        def write_from_another_connection(statement: str) -> None:
            if "CREATE TRIGGER" in statement and "messages_ai" in statement and not concurrent_write_failed:
                other = sqlite3.connect(str(self.store.database_path), timeout=0)
                try:
                    insert_message(other)
                    concurrent_write_failed.append(False)
                except sqlite3.OperationalError:
                    concurrent_write_failed.append(True)
                finally:
                    other.close()

        self.store._conn.set_trace_callback(write_from_another_connection)
        try:
            self.store.initialize()
        finally:
            self.store._conn.set_trace_callback(None)
        if concurrent_write_failed == [True]:
            other = sqlite3.connect(str(self.store.database_path))
            try:
                insert_message(other)
            finally:
                other.close()

        self.assertEqual(self.store.search_messages("upgrade")[0]["message_id"], 16)

    def test_current_archive_missing_full_text_triggers_is_repaired(self) -> None:
        def message(message_id: int, text: str) -> MessageRecord:
            now = utc_now_iso()
            return MessageRecord(
                source=SOURCE_TELEGRAM, chat_id=-1001, message_id=message_id, sent_at=now, ingested_at=now, text=text
            )

        with self.store._lock:
            self.store._conn.execute("DROP TRIGGER messages_ai")
            self.store._conn.commit()
        self.store.upsert_message(message(17, "interrupted trigger replacement"), event_type="new")

        self.store.initialize()
        self.store.upsert_message(message(18, "after reopening interrupted archive"), event_type="new")

        self.assertEqual(sorted(item["message_id"] for item in self.store.search_messages("interrupted")), [17, 18])

    def test_upgrade_repairs_existing_empty_fts_index(self) -> None:
        now = utc_now_iso()
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1001,
                message_id=14,
                sent_at=now,
                ingested_at=now,
                text="legacy index repair payload",
            ),
            event_type="new",
        )
        with self.store._lock:
            self.store._conn.executescript(
                """
                DROP TRIGGER IF EXISTS messages_ai;
                DROP TRIGGER IF EXISTS messages_ad;
                DROP TRIGGER IF EXISTS messages_au;
                DROP TABLE message_fts;
                CREATE VIRTUAL TABLE message_fts USING fts5(
                  text,
                  sender_name,
                  content='messages',
                  content_rowid='rowid'
                );
                """
            )
            self.store.set_meta("schema_version", str(SCHEMA_VERSION - 1))
            self.store._conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION - 1}")
            self.store._conn.commit()
        self.assertEqual(self.store.search_messages("legacy"), [])

        self.store.initialize()

        self.assertEqual(self.store.search_messages("legacy")[0]["message_id"], 14)

    def test_clear_old_message_raw_json_keeps_structured_message_data(self) -> None:
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1001,
                message_id=1,
                sent_at="2026-01-01T00:00:00+00:00",
                ingested_at="2026-01-01T00:00:00+00:00",
                text="old searchable payload",
                raw_json='{"message":"old searchable payload","media":{"_":"MessageMediaPhoto"}}',
            ),
            event_type="new",
        )
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1001,
                message_id=2,
                sent_at="2026-01-10T00:00:00+00:00",
                ingested_at="2026-01-10T00:00:00+00:00",
                text="new searchable payload",
                raw_json='{"message":"new searchable payload"}',
            ),
            event_type="new",
        )

        stats = self.store.message_raw_json_stats(cutoff_sent_at="2026-01-07T00:00:00+00:00")
        removed = self.store.clear_message_raw_json_before("2026-01-07T00:00:00+00:00")
        messages = self.store.list_latest_messages(limit=2)["items"]

        self.assertEqual(stats["message_count"], 1)
        self.assertEqual(removed["message_count"], 1)
        by_id = {item["message_id"]: item for item in messages}
        self.assertIsNone(by_id[1]["raw_json"])
        self.assertEqual(by_id[1]["text"], "old searchable payload")
        self.assertIsNotNone(by_id[2]["raw_json"])
        self.assertEqual(self.store.search_messages("old")[0]["message_id"], 1)

    def test_clear_old_message_raw_json_commits_in_batches(self) -> None:
        for message_id in range(10, 15):
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    chat_id=-1001,
                    message_id=message_id,
                    sent_at="2026-01-01T00:00:00+00:00",
                    ingested_at="2026-01-01T00:00:00+00:00",
                    text=f"old payload {message_id}",
                    raw_json=f'{{"message_id":{message_id}}}',
                ),
                event_type="new",
            )

        statements: list[str] = []
        self.store._conn.set_trace_callback(statements.append)
        try:
            removed = self.store.clear_message_raw_json_before(
                "2026-01-07T00:00:00+00:00",
                batch_size=2,
            )
        finally:
            self.store._conn.set_trace_callback(None)

        self.assertEqual(removed["message_count"], 5)
        self.assertEqual(
            sum(statement.strip().upper() == "COMMIT" for statement in statements),
            3,
        )
        self.assertEqual(
            self.store.message_raw_json_stats(cutoff_sent_at="2026-01-07T00:00:00+00:00")[
                "message_count"
            ],
            0,
        )

    def test_reaction_skips_unarchived_message_without_creating_skeleton(self) -> None:
        seq = self.store.update_reactions(
            SOURCE_TELEGRAM,
            -1003,
            12,
            reactions={"results": [{"reaction": "like", "count": 1}]},
            event_at=utc_now_iso(),
        )
        self.assertIsNone(seq)
        self.assertFalse(self.store._conn.in_transaction)
        other = sqlite3.connect(str(self.store.database_path), isolation_level=None, timeout=0.1)
        try:
            other.execute("BEGIN IMMEDIATE")
            other.execute("ROLLBACK")
        finally:
            other.close()
        self.assertEqual(self.store.list_messages_after(after_event_seq=0)["items"], [])
        self.assertEqual(self.store.list_events(after=0)["items"], [])

        now = utc_now_iso()
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                chat_id=-1003,
                message_id=13,
                sent_at=now,
                ingested_at=now,
                text="archived msg",
            ),
            event_type="new",
        )
        updated_seq = self.store.update_reactions(
            SOURCE_TELEGRAM,
            -1003,
            13,
            reactions={"results": [{"reaction": "like", "count": 1}]},
            event_at=now,
        )
        self.assertIsNotNone(updated_seq)
        messages = self.store.list_latest_messages()["items"]
        self.assertEqual([item["message_id"] for item in messages], [13])
        self.assertEqual(messages[0]["reactions_json"]["results"][0]["reaction"], "like")

    def test_mark_deleted_without_chat_matches_unique_non_channel_message_only(self) -> None:
        now = utc_now_iso()
        for chat_id, message_id, text in (
            (555001, 10, "dm message"),
            (-777001, 11, "basic group message"),
            (-1000000000999, 12, "channel message"),
            (555001, 13, "ambiguous dm"),
            (-777001, 13, "ambiguous group"),
        ):
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=chat_id,
                    message_id=message_id,
                    sent_at=now,
                    ingested_at=now,
                    text=text,
                ),
                event_type="new",
            )

        seqs = self.store.mark_deleted_without_chat(
            SOURCE_TELEGRAM,
            "main",
            [10, 11, 12, 13, 999],
            event_at=now,
        )
        self.assertEqual(len(seqs), 2)
        self.assertFalse(self.store._conn.in_transaction)
        by_key = {
            (item["chat_id"], item["message_id"]): item
            for item in self.store.list_latest_messages(limit=20)["items"]
        }
        self.assertIsNotNone(by_key[(555001, 10)]["deleted_at"])
        self.assertIsNotNone(by_key[(-777001, 11)]["deleted_at"])
        self.assertIsNone(by_key[(-1000000000999, 12)]["deleted_at"])
        self.assertIsNone(by_key[(555001, 13)]["deleted_at"])
        self.assertIsNone(by_key[(-777001, 13)]["deleted_at"])
        self.assertEqual(len(by_key), 5)

    def test_same_chat_message_can_exist_in_multiple_accounts(self) -> None:
        now = utc_now_iso()
        for account_id, text in (("main", "from main"), ("alt", "from alt")):
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id=account_id,
                    chat_id=-1001,
                    message_id=20,
                    sent_at=now,
                    ingested_at=now,
                    text=text,
                ),
                event_type="new",
            )

        messages = self.store.list_messages_after(after_event_seq=0)
        self.assertEqual(len(messages["items"]), 2)
        self.assertEqual({item["account_id"] for item in messages["items"]}, {"main", "alt"})

    def test_latest_messages_returns_newest_sent_messages_first(self) -> None:
        self.store.upsert_chat(ChatRecord(source=SOURCE_TELEGRAM, chat_id=-1001, title="Known Chat"))
        messages = (
            (1, "2026-01-01T00:00:00+00:00"),
            (2, "2026-01-03T00:00:00+00:00"),
            (3, "2026-01-02T00:00:00+00:00"),
        )
        for message_id, sent_at in messages:
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    chat_id=-1001,
                    message_id=message_id,
                    sent_at=sent_at,
                    ingested_at=utc_now_iso(),
                    text=f"message {message_id}",
                ),
                event_type="new",
            )

        latest = self.store.list_latest_messages(limit=2)

        self.assertEqual([item["message_id"] for item in latest["items"]], [2, 3])
        self.assertEqual([item["chat_title"] for item in latest["items"]], ["Known Chat", "Known Chat"])
        self.assertEqual(latest["next_cursor"], 3)
        self.assertTrue(latest["has_more"])

    def test_topic_message_latest_includes_origin_title(self) -> None:
        self.store.upsert_chat(ChatRecord(source=SOURCE_TELEGRAM, account_id="main", chat_id=-1001, title="Forum"))
        self.store.upsert_origin(
            OriginRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                topic_id=42,
                origin_type="topic",
                parent_origin_id=-1001,
                title="Topic One",
            )
        )
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-1001,
                topic_id=42,
                message_id=4,
                sent_at="2026-01-04T00:00:00+00:00",
                ingested_at=utc_now_iso(),
                text="topic payload",
            ),
            event_type="new",
        )

        latest = self.store.list_latest_messages(limit=1)

        self.assertEqual(latest["items"][0]["chat_title"], "Forum")
        self.assertEqual(latest["items"][0]["origin_title"], "Topic One")


if __name__ == "__main__":
    unittest.main()
