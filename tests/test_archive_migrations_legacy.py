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


def _schema_shape(conn: sqlite3.Connection) -> dict[str, object]:
    shape: dict[str, object] = {}
    rows = conn.execute(
        "SELECT type, name, tbl_name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()
    for kind, name, table, sql in rows:
        if kind == "table" and not name.startswith("message_fts_"):
            columns = sorted(tuple(row[1:]) for row in conn.execute(f"PRAGMA table_info({name})"))
            indexes = sorted(
                (
                    tuple(row[2:]),
                    tuple(info[2] for info in conn.execute(f"PRAGMA index_info('{row[1]}')")),
                )
                for row in conn.execute(f"PRAGMA index_list({name})")
            )
            shape[name] = (kind, columns, indexes)
        elif kind in {"index", "trigger"}:
            shape[name] = (kind, table, " ".join(str(sql).split()))
    return shape



class ArchiveMigrationsLegacyTest(unittest.TestCase):
    def test_schema_snapshot_matches_migrated_schema(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "archive.db"
            store = ArchiveStore(database_path)
            store.initialize()
            store.close()
            conn = sqlite3.connect(database_path)
            conn.executescript(
                """
                UPDATE meta SET value = '12' WHERE key = 'schema_version';
                PRAGMA user_version = 12;
                """
            )
            conn.close()
            upgraded = ArchiveStore(database_path)
            upgraded.initialize()
            upgraded.close()

            snapshot = sqlite3.connect(":memory:")
            migrated = sqlite3.connect(database_path)
            try:
                snapshot.executescript(
                    (Path(__file__).parents[1] / "src/tele_mess_core/archive/schema.sql").read_text()
                )
                self.assertEqual(_schema_shape(snapshot), _schema_shape(migrated))
            finally:
                snapshot.close()
                migrated.close()

    def test_initialize_on_current_database_changes_no_schema(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "archive.db"
            store = ArchiveStore(database_path)
            store.initialize()
            store.close()
            conn = sqlite3.connect(database_path)
            cookie = conn.execute("PRAGMA schema_version").fetchone()[0]
            conn.close()

            reopened = ArchiveStore(database_path)
            reopened.initialize()
            reopened.close()

            conn = sqlite3.connect(database_path)
            try:
                self.assertEqual(conn.execute("PRAGMA schema_version").fetchone()[0], cookie)
            finally:
                conn.close()

    def test_current_database_missing_its_id_gets_one_without_schema_changes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "archive.db"
            store = ArchiveStore(database_path)
            store.initialize()
            store.close()
            conn = sqlite3.connect(database_path)
            conn.execute("DELETE FROM meta WHERE key = 'database_id'")
            conn.commit()
            cookie = conn.execute("PRAGMA schema_version").fetchone()[0]
            conn.close()

            reopened = ArchiveStore(database_path)
            reopened.initialize()
            database_id = reopened.get_meta("database_id")
            reopened.close()

            self.assertIsNotNone(database_id)
            conn = sqlite3.connect(database_path)
            try:
                self.assertEqual(conn.execute("PRAGMA schema_version").fetchone()[0], cookie)
            finally:
                conn.close()

    def test_initialize_rejects_newer_database_before_schema_changes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "future.db"
            conn = sqlite3.connect(database_path)
            conn.executescript(
                f"""
                CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                INSERT INTO meta(key, value) VALUES('schema_version', '{SCHEMA_VERSION}');
                CREATE TABLE future_only(value TEXT);
                INSERT INTO future_only(value) VALUES('preserve-me');
                PRAGMA user_version = {SCHEMA_VERSION + 1};
                """
            )
            conn.close()

            store = ArchiveStore(database_path)
            try:
                with self.assertRaisesRegex(RuntimeError, "newer than supported"):
                    store.initialize()
            finally:
                store.close()

            conn = sqlite3.connect(database_path)
            try:
                self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0], "delete")
                self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION + 1)
                self.assertEqual(
                    conn.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()[0],
                    str(SCHEMA_VERSION),
                )
                self.assertEqual(conn.execute("SELECT value FROM future_only").fetchone()[0], "preserve-me")
                self.assertIsNone(
                    conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table' AND name='messages'"
                    ).fetchone()
                )
            finally:
                conn.close()

    def test_previous_version_initialize_repairs_missing_sticker_download_column(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "archive.db"
            conn = sqlite3.connect(database_path)
            conn.executescript(
                f"""
                CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                INSERT INTO meta(key, value) VALUES('schema_version', '{SCHEMA_VERSION - 1}');
                PRAGMA user_version = {SCHEMA_VERSION - 1};
                CREATE TABLE backup_policies (
                  source TEXT NOT NULL,
                  account_id TEXT NOT NULL,
                  origin_id INTEGER NOT NULL,
                  topic_id INTEGER NOT NULL DEFAULT 0,
                  enabled INTEGER NOT NULL DEFAULT 0,
                  capture_text INTEGER NOT NULL DEFAULT 1,
                  capture_media_metadata INTEGER NOT NULL DEFAULT 1,
                  download_media INTEGER NOT NULL DEFAULT 0,
                  tags TEXT,
                  updated_at TEXT NOT NULL,
                  PRIMARY KEY (source, account_id, origin_id, topic_id)
                );
                INSERT INTO backup_policies(
                  source, account_id, origin_id, topic_id, enabled,
                  capture_text, capture_media_metadata, download_media, tags, updated_at
                ) VALUES(
                  'telegram', 'main', -1001, 0, 1,
                  1, 1, 0, 'important', '2026-01-01T00:00:00+00:00'
                );
                """
            )
            conn.close()

            store = ArchiveStore(database_path)
            try:
                store.initialize()
                policy = store.get_backup_policy(SOURCE_TELEGRAM, "main", -1001)
                assert policy is not None
                self.assertFalse(policy["download_stickers"])
                self.assertEqual(store.state()["schema_version"], SCHEMA_VERSION)
            finally:
                store.close()

    def test_upgrade_keeps_healthy_fts_index(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "archive.db"
            store = ArchiveStore(database_path)
            store.initialize()
            store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    chat_id=-1001,
                    message_id=1,
                    sent_at="2026-01-01T00:00:00+00:00",
                    ingested_at="2026-01-01T00:00:00+00:00",
                    text="healthy migration index",
                ),
                event_type="new",
            )
            self.assertEqual(len(store.search_messages("healthy")), 1)
            store.close()

            conn = sqlite3.connect(database_path)
            conn.executescript(
                f"""
                UPDATE meta SET value = '{SCHEMA_VERSION - 1}' WHERE key = 'schema_version';
                PRAGMA user_version = {SCHEMA_VERSION - 1};
                """
            )
            conn.close()

            upgraded = ArchiveStore(database_path)
            try:
                upgraded.initialize()
                self.assertEqual(upgraded.state()["schema_version"], SCHEMA_VERSION)
                self.assertEqual(len(upgraded.search_messages("healthy")), 1)
            finally:
                upgraded.close()

    def test_v19_backup_policy_migration_disables_sticker_download_by_default(self) -> None:
        conn = sqlite3.connect(":memory:")
        conn.executescript(
            """
            CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            INSERT INTO meta(key, value) VALUES('schema_version', '18');
            PRAGMA user_version = 18;
            CREATE TABLE backup_policies (
              source TEXT NOT NULL,
              account_id TEXT NOT NULL,
              origin_id INTEGER NOT NULL,
              topic_id INTEGER NOT NULL DEFAULT 0,
              enabled INTEGER NOT NULL DEFAULT 0,
              capture_text INTEGER NOT NULL DEFAULT 1,
              capture_media_metadata INTEGER NOT NULL DEFAULT 1,
              download_media INTEGER NOT NULL DEFAULT 0,
              tags TEXT,
              updated_at TEXT NOT NULL,
              PRIMARY KEY (source, account_id, origin_id, topic_id)
            );
            INSERT INTO backup_policies(
              source, account_id, origin_id, topic_id, enabled,
              capture_text, capture_media_metadata, download_media, tags, updated_at
            ) VALUES(
              'telegram', 'main', -1001, 0, 1,
              1, 1, 1, 'important', '2026-01-01T00:00:00+00:00'
            );
            """
        )

        apply_migrations(conn, 18, 19)

        columns = {row[1] for row in conn.execute("PRAGMA table_info(backup_policies)")}
        self.assertIn("download_stickers", columns)
        self.assertEqual(
            conn.execute(
                "SELECT download_stickers FROM backup_policies WHERE account_id = 'main'"
            ).fetchone()[0],
            0,
        )
        self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 19)
        self.assertEqual(conn.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()[0], "19")
        conn.close()

    def test_v18_capture_cursor_migration_splits_legacy_watermark_and_marks_rescan(self) -> None:
        conn = sqlite3.connect(":memory:")
        conn.executescript(
            """
            CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            INSERT INTO meta(key, value) VALUES('schema_version', '17');
            PRAGMA user_version = 17;
            CREATE TABLE capture_cursors (
              source TEXT NOT NULL,
              account_id TEXT NOT NULL,
              origin_id INTEGER NOT NULL,
              topic_id INTEGER NOT NULL DEFAULT 0,
              last_message_id INTEGER NOT NULL DEFAULT 0,
              last_message_at TEXT,
              last_backfill_at TEXT,
              updated_at TEXT NOT NULL,
              raw_json TEXT,
              PRIMARY KEY (source, account_id, origin_id, topic_id)
            );
            INSERT INTO capture_cursors(
              source, account_id, origin_id, topic_id, last_message_id,
              last_message_at, last_backfill_at, updated_at, raw_json
            ) VALUES(
              'telegram', 'main', -1001, 0, 42,
              '2026-01-02T00:00:00+00:00', '2026-01-03T00:00:00+00:00',
              '2026-01-03T00:00:00+00:00', '{"count":5}'
            );
            """
        )

        apply_migrations(conn, 17, 18)

        columns = {row[1] for row in conn.execute("PRAGMA table_info(capture_cursors)")}
        self.assertTrue(
            {
                "history_scanned_through_id",
                "observed_max_message_id",
                "backfill_head_message_id",
                "backfill_status",
                "backfill_error",
                "backfill_count",
            }
            <= columns
        )
        row = conn.execute(
            """
            SELECT last_message_id, history_scanned_through_id, observed_max_message_id,
                   last_message_at, last_backfill_at, raw_json, backfill_status
            FROM capture_cursors
            """
        ).fetchone()
        assert row is not None
        self.assertEqual(row[:3], (42, 0, 42))
        self.assertEqual(row[3], "2026-01-02T00:00:00+00:00")
        self.assertEqual(row[4], "2026-01-03T00:00:00+00:00")
        self.assertEqual(row[5], '{"count":5}')
        self.assertEqual(row[6], "migration_rescan")
        self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 18)
        self.assertEqual(conn.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()[0], "18")
        conn.close()

    def test_v16_retry_migration_sanitizes_codex_usage_limit_errors(self) -> None:
        conn = sqlite3.connect(":memory:")
        conn.executescript(
            """
            CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            INSERT INTO meta(key, value) VALUES('schema_version', '16');
            PRAGMA user_version = 16;
            CREATE TABLE daily_summary_jobs (
              job_id TEXT PRIMARY KEY,
              status TEXT NOT NULL,
              error TEXT,
              progress_json TEXT,
              lease_until TEXT,
              started_at TEXT NOT NULL,
              updated_at TEXT NOT NULL
            );
            CREATE TABLE daily_summary_runs (
              run_id TEXT PRIMARY KEY,
              status TEXT NOT NULL,
              error TEXT,
              progress_json TEXT,
              started_at TEXT NOT NULL
            );
            INSERT INTO daily_summary_jobs(job_id, status, error, progress_json, started_at, updated_at)
            VALUES(
              'job_limit', 'failed',
              'private prompt then You''ve hit your usage limit https://chatgpt.com/codex/settings/usage',
              '{"error":"private prompt"}',
              '2026-07-10T00:00:00+00:00', '2026-07-10T00:00:00+00:00'
            );
            INSERT INTO daily_summary_runs(run_id, status, error, progress_json, started_at)
            VALUES(
              'sum_limit', 'failed',
              'private prompt then You''ve hit your usage limit',
              '{"error":"private prompt"}',
              '2026-07-10T00:00:00+00:00'
            );
            """
        )

        apply_migrations(conn, 16, 17)

        for table in ("daily_summary_jobs", "daily_summary_runs"):
            error, progress_json = conn.execute(
                f"SELECT error, progress_json FROM {table} LIMIT 1"
            ).fetchone()
            self.assertEqual(error, "Codex usage limit reached")
            progress = json.loads(progress_json)
            self.assertEqual(progress["error"], "Codex usage limit reached")
            self.assertEqual(progress["error_kind"], "codex_usage_limit")
            self.assertEqual(progress["retryable"], 1)
        conn.close()

    def test_v1_database_migrates_to_account_aware_schema(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "archive.db"
            conn = sqlite3.connect(db_path)
            conn.executescript(
                """
                CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                INSERT INTO meta(key, value) VALUES('schema_version', '1');
                CREATE TABLE chats (
                  source TEXT NOT NULL, chat_id INTEGER NOT NULL, title TEXT, username TEXT,
                  kind TEXT, updated_at TEXT NOT NULL, raw_json TEXT, PRIMARY KEY(source, chat_id)
                );
                CREATE TABLE users (
                  source TEXT NOT NULL, user_id INTEGER NOT NULL, username TEXT, display_name TEXT,
                  is_bot INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL, raw_json TEXT,
                  PRIMARY KEY(source, user_id)
                );
                CREATE TABLE messages (
                  source TEXT NOT NULL, chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
                  topic_id INTEGER, sender_id INTEGER, sender_name TEXT, sender_username TEXT,
                  sent_at TEXT NOT NULL, edited_at TEXT, ingested_at TEXT NOT NULL,
                  deleted_at TEXT, text TEXT, has_media INTEGER NOT NULL DEFAULT 0,
                  media_kind TEXT, grouped_id TEXT, reply_to_message_id INTEGER,
                  forward_from_id TEXT, forward_from_name TEXT, permalink TEXT,
                  reactions_json TEXT, raw_json TEXT, version INTEGER NOT NULL DEFAULT 1,
                  PRIMARY KEY(source, chat_id, message_id)
                );
                CREATE TABLE events (
                  seq INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL,
                  event_type TEXT NOT NULL, chat_id INTEGER NOT NULL, message_id INTEGER,
                  event_at TEXT NOT NULL, payload_json TEXT NOT NULL
                );
                INSERT INTO messages(source, chat_id, message_id, sent_at, ingested_at, text)
                VALUES('telegram', -1001, 1, '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:01+00:00', 'old');
                INSERT INTO events(source, event_type, chat_id, message_id, event_at, payload_json)
                VALUES('telegram', 'new', -1001, 1, '2026-01-01T00:00:01+00:00', '{}');
                """
            )
            conn.commit()
            conn.close()

            store = ArchiveStore(db_path)
            try:
                store.initialize()
                self.assertEqual(store.state()["schema_version"], SCHEMA_VERSION)
                messages = store.list_messages_after(after_event_seq=0)
                self.assertEqual(messages["items"][0]["account_id"], "default")
                self.assertEqual(store.list_accounts()[0]["account_id"], "default")
            finally:
                store.close()

    def test_v12_job_schema_migrates_to_durable_queue_outbox_delivery_and_message_points(self) -> None:
        conn = sqlite3.connect(":memory:")
        try:
            conn.executescript(
                """
                CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                INSERT INTO meta(key, value) VALUES('schema_version', '12');
                PRAGMA user_version = 12;
                CREATE TABLE daily_summary_jobs (
                  job_id TEXT PRIMARY KEY,
                  status TEXT NOT NULL,
                  date TEXT,
                  timezone TEXT,
                  scope_json TEXT,
                  package_run_id TEXT,
                  summary_run_id TEXT,
                  provider TEXT,
                  progress_total INTEGER NOT NULL DEFAULT 0,
                  progress_current INTEGER NOT NULL DEFAULT 0,
                  progress_label TEXT,
                  progress_json TEXT,
                  cancel_requested_at TEXT,
                  error TEXT,
                  started_at TEXT NOT NULL,
                  finished_at TEXT,
                  updated_at TEXT NOT NULL
                );
                INSERT INTO daily_summary_jobs(job_id, status, started_at, updated_at)
                VALUES('legacy_job', 'queued', '2026-07-01T00:00:00+00:00', '2026-07-01T00:00:00+00:00');
                CREATE TABLE daily_summary_records (
                  summary_id TEXT PRIMARY KEY,
                  run_id TEXT NOT NULL,
                  date TEXT,
                  content_json TEXT,
                  created_at TEXT NOT NULL
                );
                INSERT INTO daily_summary_records(summary_id, run_id, date, content_json, created_at)
                VALUES(
                  'legacy_summary',
                  'sum_legacy',
                  '2026-07-01',
                  '{"record_type":"important_origin"}',
                  '2026-07-01T00:00:00+00:00'
                );
                """
            )

            apply_migrations(conn, 12, 19)

            columns = {row[1] for row in conn.execute("PRAGMA table_info(daily_summary_jobs)")}
            self.assertTrue(
                {
                    "request_json",
                    "dedupe_key",
                    "worker_id",
                    "lease_until",
                    "heartbeat_at",
                    "attempt",
                    "retry_at",
                    "retry_count",
                }
                <= columns
            )
            self.assertIsNotNone(
                conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='delivery_outbox'").fetchone()
            )
            self.assertIsNotNone(
                conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='daily_summary_delivery'").fetchone()
            )
            self.assertIsNotNone(
                conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='daily_message_points'").fetchone()
            )
            self.assertEqual(
                conn.execute("SELECT record_type FROM daily_summary_records WHERE summary_id='legacy_summary'").fetchone()[0],
                "important_origin",
            )
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 19)
            self.assertEqual(
                conn.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()[0],
                "19",
            )
            self.assertEqual(conn.execute("SELECT status FROM daily_summary_jobs WHERE job_id='legacy_job'").fetchone()[0], "queued")

            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(
                    "INSERT INTO daily_summary_jobs(job_id, status, started_at, updated_at) VALUES(?, ?, ?, ?)",
                    ("bad_job", "unknown", "2026-07-01T00:00:00+00:00", "2026-07-01T00:00:00+00:00"),
                )
        finally:
            conn.close()

    def test_v15_archive_initialize_adds_record_type_before_indexing_it(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "archive.db"
            conn = sqlite3.connect(db_path)
            conn.executescript(
                """
                CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                INSERT INTO meta(key, value) VALUES('schema_version', '15');
                PRAGMA user_version = 15;
                CREATE TABLE daily_summary_records (
                  summary_id TEXT PRIMARY KEY,
                  run_id TEXT NOT NULL,
                  package_run_id TEXT,
                  date TEXT,
                  timezone TEXT,
                  scope_json TEXT,
                  tags_json TEXT,
                  tags_csv TEXT,
                  important INTEGER NOT NULL DEFAULT 0,
                  provider TEXT,
                  title TEXT,
                  content_md TEXT NOT NULL,
                  content_json TEXT,
                  summary_path TEXT,
                  origin_count INTEGER NOT NULL DEFAULT 0,
                  group_count INTEGER NOT NULL DEFAULT 0,
                  image_count INTEGER NOT NULL DEFAULT 0,
                  content_length INTEGER NOT NULL DEFAULT 0,
                  deleted_at TEXT,
                  created_at TEXT NOT NULL,
                  updated_at TEXT NOT NULL
                );
                INSERT INTO daily_summary_records(
                  summary_id, run_id, date, content_md, content_json, created_at, updated_at
                ) VALUES(
                  'legacy_v15', 'sum_v15', '2026-07-01', '# legacy',
                  '{"record_type":"important_origin"}',
                  '2026-07-01T00:00:00+00:00', '2026-07-01T00:00:00+00:00'
                );
                """
            )
            conn.commit()
            conn.close()

            store = ArchiveStore(db_path)
            try:
                store.initialize()
                self.assertEqual(store.state()["schema_version"], SCHEMA_VERSION)
                record = store.get_daily_summary_record(summary_id="legacy_v15")
                assert record is not None
                self.assertEqual(record["record_type"], "important_origin")
                self.assertEqual(store.list_daily_message_points(), [])
            finally:
                store.close()

    def test_failed_versioned_migration_rolls_back_schema_and_version(self) -> None:
        conn = sqlite3.connect(":memory:")
        conn.execute("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute("INSERT INTO meta(key, value) VALUES('schema_version', '15')")
        conn.execute("PRAGMA user_version = 15")
        conn.commit()

        def failing_migration(connection: sqlite3.Connection) -> None:
            connection.execute("CREATE TABLE should_rollback(id INTEGER PRIMARY KEY)")
            raise RuntimeError("migration failed")

        try:
            with patch.dict(MIGRATIONS, {16: failing_migration}):
                with self.assertRaisesRegex(RuntimeError, "migration failed"):
                    apply_migrations(conn, 15, 16)
            self.assertIsNone(
                conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='should_rollback'").fetchone()
            )
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 15)
            self.assertEqual(
                conn.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()[0],
                "15",
            )
        finally:
            conn.close()

    def test_migration_20_rebuilds_delivery_outbox_with_content_kind_and_failed_status(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "v19.db"
            conn = sqlite3.connect(str(db_path))
            conn.executescript(
                """
                CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                INSERT INTO meta(key, value) VALUES('schema_version', '19');
                CREATE TABLE delivery_outbox (
                  outbox_id TEXT PRIMARY KEY,
                  summary_run_id TEXT NOT NULL,
                  job_id TEXT,
                  account_id TEXT NOT NULL,
                  origin_id INTEGER NOT NULL,
                  topic_id INTEGER NOT NULL DEFAULT 0,
                  chunk_index INTEGER NOT NULL,
                  chunk_count INTEGER NOT NULL,
                  content TEXT NOT NULL,
                  status TEXT NOT NULL DEFAULT 'pending',
                  attempts INTEGER NOT NULL DEFAULT 0,
                  message_id INTEGER,
                  last_error TEXT,
                  next_attempt_at TEXT,
                  created_at TEXT NOT NULL,
                  updated_at TEXT NOT NULL,
                  sent_at TEXT,
                  UNIQUE(summary_run_id, account_id, origin_id, topic_id, chunk_index)
                );
                INSERT INTO delivery_outbox(
                  outbox_id, summary_run_id, job_id, account_id, origin_id, topic_id,
                  chunk_index, chunk_count, content, status, attempts, created_at, updated_at
                ) VALUES
                (
                  'out_v19_1', 'sum_v19', 'job_v19', 'main', -9001, 0,
                  1, 2, 'legacy chunk', 'sent', 1, '2026-07-03T00:00:00+00:00', '2026-07-03T00:00:00+00:00'
                ),
                (
                  'out_v19_inflight_1', 'sum_v19_inflight', 'job_v19_inflight', 'main', -9001, 0,
                  1, 2, 'in flight chunk', 'sending', 1, '2026-07-03T00:00:00+00:00', '2026-07-03T00:00:00+00:00'
                ),
                (
                  'out_v19_inflight_2', 'sum_v19_inflight', 'job_v19_inflight', 'main', -9001, 0,
                  2, 2, 'trailing chunk', 'pending', 0, '2026-07-03T00:00:00+00:00', '2026-07-03T00:00:00+00:00'
                ),
                (
                  'out_v19_retry_1', 'sum_v19_retry', 'job_v19_retry', 'main', -9001, 0,
                  1, 2, 'attempted retry chunk', 'retry', 1, '2026-07-03T00:00:00+00:00', '2026-07-03T00:00:00+00:00'
                ),
                (
                  'out_v19_retry_2', 'sum_v19_retry', 'job_v19_retry', 'main', -9001, 0,
                  2, 2, 'retry trailing chunk', 'pending', 0, '2026-07-03T00:00:00+00:00', '2026-07-03T00:00:00+00:00'
                ),
                (
                  'out_v19_pending', 'sum_v19_pending', 'job_v19_pending', 'main', -9001, 0,
                  1, 1, 'pending chunk', 'pending', 0, '2026-07-03T00:00:00+00:00', '2026-07-03T00:00:00+00:00'
                );
                PRAGMA user_version = 19;
                """
            )
            conn.commit()
            conn.close()

            store = ArchiveStore(db_path)
            try:
                store.initialize()
                self.assertEqual(store.state()["schema_version"], SCHEMA_VERSION)
                rows = store.list_delivery_outbox(summary_run_id="sum_v19")
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]["content_kind"], "summary")
                self.assertEqual(rows[0]["status"], "sent")
                self.assertIsNotNone(rows[0]["send_random_id"])

                inflight_rows = {
                    row["outbox_id"]: row for row in store.list_delivery_outbox(summary_run_id="sum_v19_inflight")
                }
                self.assertEqual(inflight_rows["out_v19_inflight_1"]["status"], "failed")
                self.assertEqual(
                    inflight_rows["out_v19_inflight_1"]["last_error"],
                    "migrated_in_flight_sending_uncertain",
                )
                self.assertEqual(inflight_rows["out_v19_inflight_2"]["status"], "failed")
                self.assertIsNone(
                    store.claim_delivery_outbox(
                        now="2026-07-03T01:00:00+00:00",
                        stale_before="2026-07-03T00:55:00+00:00",
                        summary_run_id="sum_v19_inflight",
                    )
                )

                retry_rows = {
                    row["outbox_id"]: row for row in store.list_delivery_outbox(summary_run_id="sum_v19_retry")
                }
                self.assertEqual(retry_rows["out_v19_retry_1"]["status"], "failed")
                self.assertEqual(
                    retry_rows["out_v19_retry_1"]["last_error"],
                    "migrated_attempted_delivery_uncertain",
                )
                self.assertEqual(retry_rows["out_v19_retry_2"]["status"], "failed")
                self.assertIsNone(
                    store.claim_delivery_outbox(
                        now="2026-07-03T01:00:00+00:00",
                        stale_before="2026-07-03T00:55:00+00:00",
                        summary_run_id="sum_v19_retry",
                    )
                )

                pending_rows = store.list_delivery_outbox(summary_run_id="sum_v19_pending")
                self.assertEqual(pending_rows[0]["status"], "pending")
                self.assertIsNotNone(pending_rows[0]["send_random_id"])

                store.persist_daily_summary_batch(
                    [],
                    [
                        {
                            "outbox_id": "out_new_imp_1",
                            "summary_run_id": "sum_v20",
                            "account_id": "main",
                            "origin_id": -9001,
                            "content_kind": "important_summary",
                            "chunk_index": 1,
                            "chunk_count": 2,
                            "content": "imp 1",
                        },
                        {
                            "outbox_id": "out_new_imp_2",
                            "summary_run_id": "sum_v20",
                            "account_id": "main",
                            "origin_id": -9001,
                            "content_kind": "important_summary",
                            "chunk_index": 2,
                            "chunk_count": 2,
                            "content": "imp 2",
                        },
                        {
                            "outbox_id": "out_new_pt_1",
                            "summary_run_id": "sum_v20",
                            "account_id": "main",
                            "origin_id": -9001,
                            "content_kind": "point_summary",
                            "chunk_index": 1,
                            "chunk_count": 1,
                            "content": "pt 1",
                        },
                    ],
                )
                claimed = store.claim_delivery_outbox(
                    now="2026-07-03T01:00:00+00:00",
                    stale_before="2026-07-03T00:55:00+00:00",
                    summary_run_id="sum_v20",
                )
                assert claimed is not None
                self.assertEqual(claimed["outbox_id"], "out_new_imp_1")
                self.assertEqual(claimed["claim_token"], 1)
                self.assertIsNotNone(claimed["send_random_id"])
                self.assertTrue(
                    store.fail_delivery_outbox(
                        "out_new_imp_1",
                        error="permanent",
                        now="2026-07-03T01:00:01+00:00",
                        expected_claim_token=claimed["claim_token"],
                    )
                )
                # Stale claim token update after fail is rejected
                self.assertFalse(
                    store.complete_delivery_outbox(
                        "out_new_imp_1",
                        message_id=99,
                        now="2026-07-03T01:00:02+00:00",
                        expected_claim_token=claimed["claim_token"],
                    )
                )
                by_id = {row["outbox_id"]: row for row in store.list_delivery_outbox(summary_run_id="sum_v20")}
                self.assertEqual(by_id["out_new_imp_1"]["status"], "failed")
                self.assertEqual(by_id["out_new_imp_2"]["status"], "failed")
                self.assertEqual(by_id["out_new_pt_1"]["status"], "pending")

                next_claimed = store.claim_delivery_outbox(
                    now="2026-07-03T01:00:05+00:00",
                    stale_before="2026-07-03T00:55:00+00:00",
                    summary_run_id="sum_v20",
                )
                assert next_claimed is not None
                self.assertEqual(next_claimed["outbox_id"], "out_new_pt_1")
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
