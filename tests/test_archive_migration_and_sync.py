from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest import mock

from tele_mess_core.archive import ArchiveStore
from tele_mess_core.archive.migrations import LAST_EVENT_SEQ_META, V23_EVENTS_HWM_META, migrate_v23_phased
from tele_mess_core.archive.store import SCHEMA_VERSION
from tele_mess_core.cli import main as cli_main
from tele_mess_core.config import BackfillConfig, MediaDownloadConfig, TelegramAccountConfig, load_config
from tele_mess_core.daily import (
    NO_IMPORTANT_DAILY_SUMMARY_MD,
    format_combined_daily_summary,
    read_run_content,
)
from tele_mess_core.daily_jobs import enqueue_daily_summary_job
from tele_mess_core.maintenance import (
    cleanup_daily_packages,
    cleanup_media_files,
    upgrade_and_compact_database,
)
from tele_mess_core.models import (
    AccountRecord,
    BackupPolicyRecord,
    ChatRecord,
    DailyMessagePointRecord,
    DailyPackageRunRecord,
    DailySummaryJobRecord,
    DailySummaryRecord,
    DailySummaryRunRecord,
    MediaFileRecord,
    MessageRecord,
    OperationEventRecord,
    OriginRecord,
    SOURCE_TELEGRAM,
)
from tele_mess_core.telegram.ingest import TelegramArchiveService, _user_record
from _storage_test_fixtures import (
    Document,
    MessageMediaDocument,
    MessageMediaPoll,
    MessageMediaWebPage,
    Photo,
    PhotoSize,
    StorageArchiveTestBase,
    WebPage,
    _FakeEntity,
    _FakeFileInfo,
    _FakeMediaClient,
    _FakeTelegramMessage,
    _V22_SCHEMA_SQL,
    _build_v22_database,
)


class ArchiveMigrationAndSyncTest(StorageArchiveTestBase):
    def test_phased_single_table_migration_resumability_import_provenance_and_memory_init(self) -> None:
        # 0) Verify in-memory ArchiveStore initialize(clear_plain_text_raw_json=True) succeeds without nested transaction
        mem_store = ArchiveStore(":memory:")
        try:
            mem_store.initialize(clear_plain_text_raw_json=True)
            self.assertEqual(mem_store.state()["schema_version"], 23)
        finally:
            mem_store.close()

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "archive.db"
            conn = _build_v22_database(db_path)

            conn.execute(
                "INSERT INTO accounts(source, account_id, display_name, updated_at) "
                "VALUES ('telegram', 'main', 'Main', '2026-12-01T00:00:00+00:00')"
            )
            conn.execute(
                "INSERT INTO users(source, account_id, user_id, username, display_name, is_bot, updated_at, raw_json) "
                "VALUES ('telegram', 'main', 7, 'bob', 'Bob', 0, '2026-12-01T00:00:00+00:00', '{\"bloated_user\":1}')"
            )

            # 1) Multi-event media message (new -> edit -> media_ready where event_at != ingested_at)
            conn.execute(
                """
                INSERT INTO messages(
                  source, account_id, chat_id, message_id, sent_at, edited_at, ingested_at,
                  text, has_media, media_kind, raw_json, version
                )
                VALUES (
                  'telegram', 'main', -1001, 1, '2026-12-17T10:00:00+00:00', '2026-12-17T10:05:00+00:00',
                  '2026-12-17T10:05:00+00:00', 'recent media caption', 1, 'MessageMediaPhoto',
                  '{"keep_recent_media":true}', 2
                )
                """
            )
            conn.execute(
                "INSERT INTO events(seq, event_type, source, account_id, chat_id, message_id, event_at, payload_json) "
                "VALUES (10, 'new', 'telegram', 'main', -1001, 1, '2026-12-17T10:00:00+00:00', '{}')"
            )
            conn.execute(
                "INSERT INTO events(seq, event_type, source, account_id, chat_id, message_id, event_at, payload_json) "
                "VALUES (12, 'edit', 'telegram', 'main', -1001, 1, '2026-12-17T10:05:00+00:00', '{}')"
            )
            conn.execute(
                "INSERT INTO events(seq, event_type, source, account_id, chat_id, message_id, event_at, payload_json) "
                "VALUES (15, 'media_ready', 'telegram', 'main', -1001, 1, '2026-12-17T10:09:00+00:00', '{}')"
            )

            # 2) Recent plain-text Telegram message (event_at == ingested_at -> last_event_at NULL; raw_json cleared)
            conn.execute(
                """
                INSERT INTO messages(
                  source, account_id, chat_id, message_id, sent_at, ingested_at,
                  text, has_media, raw_json, version
                )
                VALUES (
                  'telegram', 'main', -1001, 2, '2026-12-17T11:00:00+00:00',
                  '2026-12-17T11:00:01+00:00', 'plain text recent', 0, '{"drop_plain":true}', 1
                )
                """
            )
            conn.execute(
                "INSERT INTO events(seq, event_type, source, account_id, chat_id, message_id, event_at, payload_json) "
                "VALUES (20, 'new', 'telegram', 'main', -1001, 2, '2026-12-17T11:00:01+00:00', '{}')"
            )

            # 3) Recent imported NDJSON plain-text message followed by a reaction!
            #    Latest event_type is 'reaction', NOT 'import', yet import provenance MUST preserve raw_json!
            conn.execute(
                """
                INSERT INTO messages(
                  source, account_id, chat_id, message_id, sent_at, ingested_at,
                  text, has_media, raw_json, version
                )
                VALUES (
                  'telegram', 'main', -1001, 3, '2026-12-17T12:00:00+00:00',
                  '2026-12-17T12:05:00+00:00', 'imported ndjson row', 0, '{"keep_import_after_reaction":true}', 1
                )
                """
            )
            conn.execute(
                "INSERT INTO events(seq, event_type, source, account_id, chat_id, message_id, event_at, payload_json) "
                "VALUES (25, 'import', 'telegram', 'main', -1001, 3, '2026-12-17T12:00:00+00:00', '{}')"
            )
            conn.execute(
                "INSERT INTO events(seq, event_type, source, account_id, chat_id, message_id, event_at, payload_json) "
                "VALUES (26, 'reaction', 'telegram', 'main', -1001, 3, '2026-12-17T12:05:00+00:00', '{}')"
            )

            # 4) Old media message before 7-day cutoff (raw_json must be cleared by cutoff)
            conn.execute(
                """
                INSERT INTO messages(
                  source, account_id, chat_id, message_id, sent_at, ingested_at,
                  text, has_media, media_kind, raw_json, version
                )
                VALUES (
                  'telegram', 'main', -1001, 4, '2026-11-01T00:00:00+00:00',
                  '2026-11-01T00:00:01+00:00', 'old media msg', 1, 'MessageMediaDocument',
                  '{"drop_expired_media":true}', 1
                )
                """
            )
            conn.execute(
                "INSERT INTO events(seq, event_type, source, account_id, chat_id, message_id, event_at, payload_json) "
                "VALUES (30, 'backfill', 'telegram', 'main', -1001, 4, '2026-11-01T00:00:01+00:00', '{}')"
            )

            # 5) Three orphan messages without any row in events (normal, edited, deleted)
            conn.execute(
                """
                INSERT INTO messages(source, account_id, chat_id, message_id, sent_at, ingested_at, text, has_media)
                VALUES ('telegram', 'main', -1001, 5, '2026-12-18T01:00:00+00:00', '2026-12-18T01:00:00+00:00', 'orphan new', 0)
                """
            )
            conn.execute(
                """
                INSERT INTO messages(source, account_id, chat_id, message_id, sent_at, edited_at, ingested_at, text, has_media)
                VALUES ('telegram', 'main', -1001, 6, '2026-12-18T02:00:00+00:00', '2026-12-18T02:01:00+00:00', '2026-12-18T02:01:00+00:00', 'orphan edit', 0)
                """
            )
            conn.execute(
                """
                INSERT INTO messages(source, account_id, chat_id, message_id, sent_at, deleted_at, ingested_at, text, has_media)
                VALUES ('telegram', 'main', -1001, 7, '2026-12-18T03:00:00+00:00', '2026-12-18T03:05:00+00:00', '2026-12-18T03:05:00+00:00', 'orphan del', 0)
                """
            )
            conn.commit()

            # Simulate an interrupted partial v23 migration (columns added, hwm=40 recorded, row 1 pre-populated)
            conn.execute("ALTER TABLE messages ADD COLUMN event_seq INTEGER NOT NULL DEFAULT 0")
            conn.execute("ALTER TABLE messages ADD COLUMN last_event_type TEXT NOT NULL DEFAULT 'new'")
            conn.execute("ALTER TABLE messages ADD COLUMN last_event_at TEXT")
            conn.execute(
                "INSERT INTO meta(key, value) VALUES(?, '40')",
                (V23_EVENTS_HWM_META,),
            )
            conn.execute(
                "UPDATE messages SET event_seq = 15, last_event_type = 'media_ready', "
                "last_event_at = '2026-12-17T10:09:00+00:00' WHERE message_id = 1"
            )
            conn.commit()

            orig_secure_delete = int(conn.execute("PRAGMA secure_delete").fetchone()[0])
            summary = migrate_v23_phased(
                conn,
                batch_size=2,
                raw_json_cutoff_sent_at="2026-12-10T00:00:00+00:00",
                clear_plain_text_raw_json=True,
                commit_batches=True,
            )
            # Verify PRAGMA secure_delete is restored to original value
            self.assertEqual(int(conn.execute("PRAGMA secure_delete").fetchone()[0]), orig_secure_delete)

            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            conn.execute(
                "INSERT INTO meta(key, value) VALUES('schema_version', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (str(SCHEMA_VERSION),),
            )
            conn.commit()
            conn.close()

            self.assertEqual(summary["orphan_assigned"], 3)
            self.assertEqual(summary["last_event_seq"], 43)

            store = ArchiveStore(db_path)
            try:
                store.initialize()
                state = store.state()
                self.assertEqual(state["schema_version"], 23)
                self.assertEqual(state["last_event_seq"], 43)
                self.assertEqual(state["message_count"], 7)

                tables = {
                    str(r[0])
                    for r in store._conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
                }
                indexes = {
                    str(r[0])
                    for r in store._conn.execute("SELECT name FROM sqlite_master WHERE type='index'").fetchall()
                }
                self.assertNotIn("events", tables)
                self.assertNotIn("idx_messages_deleted", indexes)
                self.assertIn("idx_messages_event_seq", indexes)
                self.assertIsNone(
                    store._conn.execute("SELECT value FROM meta WHERE key = ?", (V23_EVENTS_HWM_META,)).fetchone()
                )
                self.assertEqual(
                    store._conn.execute("SELECT value FROM meta WHERE key = ?", (LAST_EVENT_SEQ_META,)).fetchone()[0],
                    "43",
                )

                plan = " ".join(
                    str(r[3])
                    for r in store._conn.execute(
                        "EXPLAIN QUERY PLAN SELECT message_id FROM messages "
                        "WHERE event_seq > ? AND event_seq > 0 ORDER BY event_seq ASC LIMIT 50",
                        (10,),
                    ).fetchall()
                )
                self.assertIn("idx_messages_event_seq", plan)

                rows = {
                    int(r["message_id"]): dict(r)
                    for r in store._conn.execute(
                        "SELECT message_id, event_seq, last_event_type, last_event_at, is_imported, raw_json FROM messages"
                    ).fetchall()
                }
                self.assertEqual(rows[1]["event_seq"], 15)
                self.assertEqual(rows[1]["last_event_type"], "media_ready")
                self.assertEqual(rows[1]["last_event_at"], "2026-12-17T10:09:00+00:00")
                self.assertIsNotNone(rows[1]["raw_json"])

                # Row 2 had event_at == ingested_at -> last_event_at stored as NULL, plain-text raw_json cleared
                self.assertEqual(rows[2]["event_seq"], 20)
                self.assertIsNone(rows[2]["last_event_at"])
                self.assertIsNone(rows[2]["raw_json"])

                # Row 3 had 'import' followed by 'reaction' -> is_imported=1, last_event_type='reaction', raw_json preserved!
                self.assertEqual(rows[3]["event_seq"], 26)
                self.assertEqual(rows[3]["last_event_type"], "reaction")
                self.assertEqual(rows[3]["is_imported"], 1)
                self.assertIsNotNone(rows[3]["raw_json"])

                # Running standalone clear_plain_text_message_raw_json after events drop ALSO preserves Row 3!
                standalone_clear = store.clear_plain_text_message_raw_json(batch_size=2)
                self.assertEqual(standalone_clear["message_count"], 0)
                row3_after = store._conn.execute(
                    "SELECT raw_json FROM messages WHERE message_id = 3"
                ).fetchone()[0]
                self.assertIsNotNone(row3_after)

                #Also verify v23 runtime upsert_message('import') followed by update_reactions keeps is_imported=1 & raw_json
                store.upsert_message(
                    MessageRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="main",
                        chat_id=-1001,
                        message_id=30,
                        sent_at="2026-12-18T05:00:00+00:00",
                        ingested_at="2026-12-18T05:00:00+00:00",
                        text="runtime imported row",
                        has_media=False,
                        raw_json='{"runtime_import":1}',
                    ),
                    event_type="import",
                )
                store.update_reactions(SOURCE_TELEGRAM, -1001, 30, {"results": ["fire"]}, account_id="main")
                store.clear_plain_text_message_raw_json()
                row30 = store._conn.execute(
                    "SELECT is_imported, last_event_type, raw_json FROM messages WHERE message_id = 30"
                ).fetchone()
                self.assertEqual((row30["is_imported"], row30["last_event_type"]), (1, "reaction"))
                self.assertIsNotNone(row30["raw_json"])

                # Row 4 was expired media -> raw_json cleared
                self.assertEqual(rows[4]["event_seq"], 30)
                self.assertIsNone(rows[4]["raw_json"])

                # Rows 5, 6, 7 were orphans -> assigned 41, 42, 43 with inferred types
                self.assertEqual((rows[5]["event_seq"], rows[5]["last_event_type"]), (41, "new"))
                self.assertEqual((rows[6]["event_seq"], rows[6]["last_event_type"]), (42, "edit"))
                self.assertEqual((rows[7]["event_seq"], rows[7]["last_event_type"]), (43, "delete"))

                # Users raw_json cleared
                user_raw = store._conn.execute("SELECT raw_json FROM users WHERE user_id = 7").fetchone()[0]
                self.assertIsNone(user_raw)

                # list_events projects COALESCE(last_event_at, ingested_at, sent_at)
                events_by_msg = {
                    int(item["message_id"]): item for item in store.list_events(after=0, limit=20)["items"]
                }
                self.assertEqual(events_by_msg[1]["event_at"], "2026-12-17T10:09:00+00:00")
                self.assertEqual(events_by_msg[2]["event_at"], "2026-12-17T11:00:01+00:00")
            finally:
                store.close()

    def test_cursor_transitions_exclusive_replace_locking_and_vacuum_into_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg_path = self._write_config(root)
            config = load_config(cfg_path)
            store = ArchiveStore(config.storage.database)
            store.initialize()
            store.upsert_account(AccountRecord(source=SOURCE_TELEGRAM, account_id="main", display_name="Main"))
            store.upsert_chat(ChatRecord(source=SOURCE_TELEGRAM, account_id="main", chat_id=500, title="DM Chat"))
            store.set_backup_policy(
                BackupPolicyRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    origin_id=500,
                    enabled=True,
                    capture_text=True,
                    download_media=True,
                )
            )

            # 1) new
            s1 = store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=500,
                    message_id=101,
                    sent_at="2026-12-18T00:00:00+00:00",
                    ingested_at="2026-12-18T00:00:01+00:00",
                    text="searchable alpha keyword",
                    has_media=True,
                    media_kind="MessageMediaPhoto",
                ),
                event_type="new",
            )
            self.assertEqual(s1, 1)

            # 2) edit
            s2 = store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=500,
                    message_id=101,
                    sent_at="2026-12-18T00:00:00+00:00",
                    edited_at="2026-12-18T00:01:00+00:00",
                    ingested_at="2026-12-18T00:01:01+00:00",
                    text="searchable beta edited",
                    has_media=True,
                    media_kind="MessageMediaPhoto",
                ),
                event_type="edit",
            )
            self.assertEqual(s2, 2)

            # 3) reaction (plus no-op reaction on missing message must not advance last_event_seq!)
            self.assertIsNone(
                store.update_reactions(SOURCE_TELEGRAM, 500, 999999, {"results": ["x"]}, account_id="main")
            )
            self.assertEqual(store.state()["last_event_seq"], 2)

            s3 = store.update_reactions(
                SOURCE_TELEGRAM,
                500,
                101,
                {"results": ["thumbsup"]},
                event_at="2026-12-18T00:02:00+00:00",
                account_id="main",
            )
            self.assertEqual(s3, 3)

            # 4) media_ready via complete_media_download_with_file
            job = store.enqueue_media_download_job(account_id="main", chat_id=500, message_id=101)
            assert job is not None
            claimed = store.claim_media_download_job("main")
            assert claimed is not None
            media_file_path = root / "media" / "main" / "500" / "photo.jpg"
            media_file_path.parent.mkdir(parents=True, exist_ok=True)
            media_file_path.write_bytes(b"jpeg-bytes")
            store.record_media_download_pending_path(
                str(claimed["job_id"]),
                expected_claim_token=int(claimed["claim_token"]),
                pending_file_path=str(media_file_path),
            )
            outcome, published = store.complete_media_download_with_file(
                job_id=str(claimed["job_id"]),
                expected_claim_token=int(claimed["claim_token"]),
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=500,
                topic_id=0,
                is_sticker_like=False,
                prepare_media=lambda: MediaFileRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=500,
                    message_id=101,
                    file_path=str(media_file_path),
                    media_kind="MessageMediaPhoto",
                    file_size=10,
                    downloaded_at="2026-12-18T00:03:00+00:00",
                ),
            )
            self.assertEqual(outcome, "completed")
            self.assertIsNotNone(published)
            self.assertEqual(store.state()["last_event_seq"], 4)
            ev_after_3 = store.list_events(after=3)
            self.assertEqual(ev_after_3["items"][0]["event_type"], "media_ready")
            self.assertEqual(ev_after_3["items"][0]["seq"], 4)
            msg_after_3 = store.list_messages_after(after_event_seq=3)["items"][0]
            self.assertEqual(msg_after_3["event_seq"], 4)
            self.assertEqual(msg_after_3["ingested_at"], "2026-12-18T00:02:00+00:00")
            self.assertEqual(len(store.list_media_files(account_id="main", chat_id=500, message_id=101)), 1)

            # 5) no-op delete on missing message must not allocate seq; resolve_and_mark_deleted_without_chat advances to 5
            self.assertEqual(store.mark_deleted(SOURCE_TELEGRAM, 500, [999999], account_id="main"), [])
            self.assertEqual(store.state()["last_event_seq"], 4)
            del_seqs, resolved = store.resolve_and_mark_deleted_without_chat(
                SOURCE_TELEGRAM,
                "main",
                [101],
                event_at="2026-12-18T00:04:00+00:00",
            )
            self.assertEqual(del_seqs, [5])
            self.assertEqual(resolved, {101: 500})
            ev_all = store.list_events(after=0)
            self.assertEqual(len(ev_all["items"]), 1)
            self.assertEqual(ev_all["items"][0]["seq"], 5)
            self.assertEqual(ev_all["items"][0]["event_type"], "delete")

            store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=500,
                    message_id=102,
                    sent_at="2026-12-18T00:05:00+00:00",
                    ingested_at="2026-12-18T00:05:00+00:00",
                    text="fts5 surviving gamma document",
                    raw_json='{"plain_should_clear":1}',
                ),
                event_type="new",
            )
            store.add_operation_event(
                OperationEventRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    operation="media_download",
                    status="ok",
                    occurred_at="2026-10-01T00:00:00+00:00",
                )
            )
            store.add_operation_event(
                OperationEventRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    operation="media_download",
                    status="failed",
                    error_code="timeout",
                    occurred_at="2026-10-01T00:00:00+00:00",
                )
            )

            # 6) While `store` is still open (idle daemon connection holding LOCK_SH),
            #    upgrade_and_compact_database(..., replace_database=True) MUST fail fast without touching archive.db!
            compact_path = root / "archive.compact.db"
            with self.assertRaisesRegex(RuntimeError, "Cannot replace active database while another connection is open"):
                upgrade_and_compact_database(
                    config,
                    vacuum_into_path=compact_path,
                    replace_database=True,
                )
            self.assertFalse(compact_path.exists())

            # Verify vacuum_into cleans up a partial target if execution fails mid-way
            partial_target = root / "partial.vacuum.db"
            real_conn = store._conn

            class _FailingVacuumConnProxy:
                def __getattr__(self, name: str):
                    return getattr(real_conn, name)

                def execute(self, sql: str, *args: object):
                    if sql.startswith("VACUUM INTO"):
                        partial_target.write_bytes(b"partial-bytes")
                        raise sqlite3.OperationalError("disk full simulated")
                    return real_conn.execute(sql, *args)

            with mock.patch.object(ArchiveStore, "_conn", new_callable=mock.PropertyMock, return_value=_FailingVacuumConnProxy()):
                with self.assertRaises(sqlite3.OperationalError):
                    store.vacuum_into(partial_target)
            self.assertFalse(partial_target.exists())

            store.close()

            # Also verify a raw external sqlite3 reader holding a SQLite SHARED lock blocks replace_database=True
            ext_reader = sqlite3.connect(str(config.storage.database))
            try:
                ext_reader.execute("BEGIN")
                ext_reader.execute("SELECT COUNT(*) FROM messages").fetchone()
                with self.assertRaisesRegex(RuntimeError, "Cannot replace active database while another connection is open"):
                    upgrade_and_compact_database(
                        config,
                        vacuum_into_path=compact_path,
                        replace_database=True,
                    )
            finally:
                ext_reader.rollback()
                ext_reader.close()

            # Now with all connections closed, exclusive upgrade + replace succeeds cleanly
            compact_res = upgrade_and_compact_database(
                config,
                clear_expired_raw_json=True,
                clear_plain_text_raw_json=True,
                prune_ok_operations_days=30,
                vacuum_into_path=compact_path,
                replace_database=True,
            )
            self.assertTrue(compact_res["replaced_database"])
            self.assertEqual(compact_res["pruned_ok_operation_events"], 1)
            self.assertFalse(compact_path.exists())

            reopened = ArchiveStore(config.storage.database)
            try:
                reopened.initialize()
                self.assertEqual(reopened.state()["last_event_seq"], 6)
                hits = reopened.search_messages("gamma")
                self.assertEqual(len(hits), 1)
                self.assertEqual(hits[0]["message_id"], 102)
                self.assertIsNone(reopened.get_message(SOURCE_TELEGRAM, "main", 500, 102)["raw_json"])
                ops = reopened.list_operation_events(account_id="main")
                self.assertEqual(len(ops), 1)
                self.assertEqual(ops[0]["status"], "failed")
            finally:
                reopened.close()

    def test_replace_database_holds_exclusive_lock_through_os_replace(self) -> None:
        import os as _os
        from tele_mess_core import maintenance as maint_mod

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "archive.db"
            store = ArchiveStore(db_path)
            store.initialize()
            store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="acc",
                    chat_id=1,
                    message_id=1,
                    sent_at="2026-12-18T00:00:00+00:00",
                    text="base",
                ),
                event_type="new",
            )
            store.close()

            cfg_path = root / "config.yml"
            cfg_path.write_text(
                f"storage:\n  data_dir: {root}\n  database: {db_path}\ntelegram:\n  api_id: 1\n  api_hash: h\n  accounts: []\nlogging:\n  level: WARNING\n  file: null\n",
                encoding="utf-8",
            )
            cfg = load_config(cfg_path, workspace_dir=root)

            real_replace = _os.replace
            rogue_write_succeeded = False

            def probed_replace(src: object, dst: object) -> None:
                nonlocal rogue_write_succeeded
                if Path(str(dst)).resolve() == db_path.resolve():
                    rogue = sqlite3.connect(str(db_path), timeout=0.05)
                    try:
                        rogue.execute("PRAGMA busy_timeout = 50")
                        rogue.execute("BEGIN IMMEDIATE")
                        rogue.execute(
                            "UPDATE messages SET text = 'lost-write' WHERE message_id = 1"
                        )
                        rogue.commit()
                        rogue_write_succeeded = True
                    except sqlite3.OperationalError:
                        pass
                    finally:
                        rogue.close()
                real_replace(src, dst)  # type: ignore[arg-type]

            with mock.patch.object(maint_mod.os, "replace", side_effect=probed_replace):
                res = upgrade_and_compact_database(
                    cfg,
                    vacuum_into_path=root / "compact.db",
                    replace_database=True,
                )
            self.assertTrue(res["replaced_database"])
            self.assertFalse(rogue_write_succeeded, "External writer must stay blocked until os.replace completes")

    def test_interrupted_migration_fences_older_runtime_and_reconciles_newer_events(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "interrupted_v23.db"
            conn = sqlite3.connect(str(db_path))
            conn.executescript(_V22_SCHEMA_SQL)
            conn.execute("INSERT INTO meta(key, value) VALUES ('schema_version', '22')")
            conn.execute("PRAGMA user_version = 22")
            for mid in (1, 2, 3):
                conn.execute(
                    """
                    INSERT INTO messages(source, account_id, chat_id, message_id, sent_at, ingested_at, text)
                    VALUES ('telegram', 'acc', -100, ?, '2026-12-18T00:00:00+00:00', '2026-12-18T00:00:00+00:00', ?)
                    """,
                    (mid, f"m{mid}"),
                )
                conn.execute(
                    """
                    INSERT INTO events(seq, source, account_id, event_type, chat_id, message_id, event_at, payload_json)
                    VALUES (?, 'telegram', 'acc', 'new', -100, ?, '2026-12-18T00:00:00+00:00', '{}')
                    """,
                    (mid, mid),
                )
            conn.commit()

            # Simulate interruption right after the first backfill batch commits.
            real_conn = conn
            commit_calls = 0

            class _InterruptAfterBatchConn:
                def __getattr__(self, name: str):
                    return getattr(real_conn, name)

                def commit(self) -> None:
                    nonlocal commit_calls
                    real_conn.commit()
                    commit_calls += 1
                    if commit_calls == 3:
                        raise RuntimeError("simulated crash mid-phased-v23-migration")

            with self.assertRaisesRegex(RuntimeError, "simulated crash mid-phased-v23-migration"):
                migrate_v23_phased(_InterruptAfterBatchConn(), batch_size=1, commit_batches=True)  # type: ignore[arg-type]

            # 1) Version fence (23) + upgrade_pending=1 are already durably committed, blocking older v22 services
            #    and blocking --no-upgrade maintenance!
            self.assertEqual(int(conn.execute("PRAGMA user_version").fetchone()[0]), 23)
            self.assertEqual(
                conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()[0],
                "23",
            )
            self.assertEqual(
                conn.execute("SELECT value FROM meta WHERE key = 'upgrade_pending'").fetchone()[0],
                "1",
            )
            with mock.patch("tele_mess_core.archive.store.SCHEMA_VERSION", 22):
                v22_attempt = ArchiveStore(db_path, create_if_missing=False)
                try:
                    with self.assertRaisesRegex(RuntimeError, "newer than supported version 22"):
                        v22_attempt.initialize()
                finally:
                    v22_attempt.close()

            no_upg = ArchiveStore(db_path, create_if_missing=False)
            try:
                with self.assertRaisesRegex(RuntimeError, "unfinished schema upgrade"):
                    no_upg.validate_compatible_without_upgrade(min_version=22)
            finally:
                no_upg.close()

            # 2) Even if a pre-fenced partial DB received a newer event (seq=10 edit on message 1 after event_seq=1),
            #    resuming v23 reconciles messages.event_seq to 10 so /sync/messages?after=1 sees it!
            conn.execute("UPDATE messages SET text = 'm1-edited' WHERE message_id = 1")
            conn.execute(
                """
                INSERT INTO events(seq, source, account_id, event_type, chat_id, message_id, event_at, payload_json)
                VALUES (10, 'telegram', 'acc', 'edit', -100, 1, '2026-12-18T00:05:00+00:00', '{}')
                """
            )
            conn.commit()
            conn.close()

            resumed = ArchiveStore(db_path)
            try:
                resumed.initialize()
                self.assertIsNone(resumed.get_meta("upgrade_pending"))
                self.assertEqual(resumed.state()["last_event_seq"], 10)
                after_1 = resumed.list_messages_after(after_event_seq=1)["items"]
                m1_items = [item for item in after_1 if item["message_id"] == 1]
                self.assertEqual(len(m1_items), 1)
                self.assertEqual(m1_items[0]["event_seq"], 10)
                self.assertEqual(m1_items[0]["text"], "m1-edited")
            finally:
                resumed.close()

    def test_no_upgrade_vacuum_into_batched_prune_and_memory_secure_delete(self) -> None:
        from tele_mess_core.maintenance import cleanup_message_raw_json

        for pragma_setting, expected_code in (("ON", 1), ("FAST", 2)):
            mem_store = ArchiveStore(":memory:")
            mem_store._conn.executescript(_V22_SCHEMA_SQL)
            mem_store._conn.execute("INSERT INTO meta(key, value) VALUES ('schema_version', '22')")
            mem_store._conn.execute("PRAGMA user_version = 22")
            mem_store._conn.execute(
                """
                INSERT INTO messages(source, account_id, chat_id, message_id, sent_at, ingested_at, text, raw_json)
                VALUES ('telegram', 'acc', 1, 1, '2026-12-18T00:00:00+00:00', '2026-12-18T00:00:00+00:00', 'hi', '{"x":1}')
                """
            )
            mem_store._conn.execute(
                """
                INSERT INTO events(seq, source, account_id, event_type, chat_id, message_id, event_at, payload_json)
                VALUES (1, 'telegram', 'acc', 'new', 1, 1, '2026-12-18T00:00:00+00:00', '{}')
                """
            )
            mem_store._conn.commit()
            mem_store._conn.execute(f"PRAGMA secure_delete = {pragma_setting}")
            self.assertEqual(int(mem_store._conn.execute("PRAGMA secure_delete").fetchone()[0]), expected_code)
            mem_store.initialize(clear_plain_text_raw_json=True)
            self.assertEqual(int(mem_store._conn.execute("PRAGMA secure_delete").fetchone()[0]), expected_code)
            self.assertEqual(mem_store.state()["schema_version"], 23)
            mem_store.close()

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            v22_db = root / "v22.db"
            conn = sqlite3.connect(str(v22_db))
            conn.executescript(_V22_SCHEMA_SQL)
            conn.execute("INSERT INTO meta(key, value) VALUES ('schema_version', '22'), ('database_id', 'db-v22')")
            conn.execute("PRAGMA user_version = 22")
            conn.execute(
                """
                INSERT INTO messages(source, account_id, chat_id, message_id, sent_at, ingested_at, text, raw_json)
                VALUES ('telegram', 'acc', 1, 1, '2025-01-01T00:00:00+00:00', '2025-01-01T00:00:00+00:00', 'old', '{"old":1}')
                """
            )
            conn.execute(
                """
                INSERT INTO events(seq, source, account_id, event_type, chat_id, message_id, event_at, payload_json)
                VALUES (7, 'telegram', 'acc', 'new', 1, 1, '2025-01-01T00:00:00+00:00', '{}')
                """
            )
            op_info = conn.execute("PRAGMA table_info(operation_events)").fetchall()
            defaults = {
                "event_id": "op_{i}",
                "operation_id": "op_{i}",
                "source": "telegram",
                "account_id": "acc",
                "component": "ingest",
                "operation": "poll",
                "action": "poll",
                "status": "ok",
                "occurred_at": "2025-01-01T00:00:00+00:00",
                "created_at": "2025-01-01T00:00:00+00:00",
            }
            cols = [
                str(r[1])
                for r in op_info
                if not (int(r[5]) == 1 and "INT" in str(r[2]).upper())
                and (str(r[1]) in defaults or (int(r[3]) == 1 and r[4] is None))
            ]
            placeholders = ", ".join("?" for _ in cols)
            col_sql = ", ".join(cols)
            for i in range(9):
                vals = [defaults.get(c, f"v_{i}").format(i=i) for c in cols]
                conn.execute(f"INSERT INTO operation_events({col_sql}) VALUES ({placeholders})", vals)
            conn.commit()
            conn.close()

            v22_store = ArchiveStore(v22_db, create_if_missing=False)
            self.assertEqual(v22_store.validate_compatible_without_upgrade(min_version=22), 22)
            compact_v22 = root / "v22-compact.db"
            res = cleanup_message_raw_json(
                v22_store,
                retention_days=30,
                clear_plain_text=True,
                prune_ok_operations_days=30,
                vacuum_into_path=compact_v22,
                batch_size=2,
            )
            self.assertEqual(res["removed"]["message_count"], 1)
            self.assertEqual(res["pruned_ok_operation_events"], 9)
            self.assertTrue(compact_v22.is_file())
            v22_store.close()

    def test_concurrent_vacuum_into_same_target_preserves_winner_backup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = ArchiveStore(root / "archive.db")
            store.initialize()
            try:
                for mid in range(1, 25):
                    store.upsert_message(
                        MessageRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="acc",
                            chat_id=1,
                            message_id=mid,
                            sent_at="2026-12-18T00:00:00+00:00",
                            text=f"hello {mid}",
                        ),
                        event_type="new",
                    )
                shared_target = root / "backup.db"
                barrier = threading.Barrier(2)
                successes: list[dict[str, object]] = []
                file_exists_errors: list[Exception] = []
                other_errors: list[Exception] = []

                def _worker() -> None:
                    worker_store = ArchiveStore(root / "archive.db")
                    try:
                        barrier.wait(timeout=5.0)
                        out = worker_store.vacuum_into(shared_target)
                        successes.append(out)
                    except FileExistsError as exc:
                        file_exists_errors.append(exc)
                    except Exception as exc:  # pragma: no cover
                        other_errors.append(exc)
                    finally:
                        worker_store.close()

                t1 = threading.Thread(target=_worker)
                t2 = threading.Thread(target=_worker)
                t1.start()
                t2.start()
                t1.join(timeout=15.0)
                t2.join(timeout=15.0)

                self.assertEqual(other_errors, [])
                self.assertEqual(len(successes), 1)
                self.assertEqual(len(file_exists_errors), 1)
                self.assertTrue(shared_target.is_file())
                self.assertGreater(shared_target.stat().st_size, 0)
                chk = sqlite3.connect(str(shared_target))
                try:
                    self.assertEqual(chk.execute("PRAGMA quick_check").fetchone()[0], "ok")
                    self.assertEqual(chk.execute("SELECT COUNT(*) FROM messages").fetchone()[0], 24)
                finally:
                    chk.close()
            finally:
                store.close()

    def test_imported_message_preserves_raw_json_on_plain_text_backfill(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = ArchiveStore(Path(tmp) / "archive.db")
            store.initialize()
            store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="acc",
                    chat_id=99,
                    message_id=123,
                    sent_at="2026-12-18T00:00:00+00:00",
                    text="imported text",
                    raw_json='{"id": 123, "legacy_import": true}',
                ),
                event_type="import",
            )
            store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="acc",
                    chat_id=99,
                    message_id=123,
                    sent_at="2026-12-18T00:00:00+00:00",
                    text="imported text",
                    raw_json=None,
                ),
                event_type="backfill",
            )
            msg = store.get_message(SOURCE_TELEGRAM, "acc", 99, 123)
            self.assertIsNotNone(msg)
            assert msg is not None
            self.assertEqual(msg["raw_json"], {"id": 123, "legacy_import": True})
            store.close()


if __name__ == "__main__":
    unittest.main()
