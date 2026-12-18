from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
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


_V22_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS accounts (
  source TEXT NOT NULL,
  account_id TEXT NOT NULL,
  display_name TEXT,
  kind TEXT,
  updated_at TEXT NOT NULL,
  raw_json TEXT,
  PRIMARY KEY (source, account_id)
);

CREATE TABLE IF NOT EXISTS account_auth (
  source TEXT NOT NULL,
  account_id TEXT NOT NULL,
  auth_state TEXT NOT NULL DEFAULT 'unknown',
  phone TEXT,
  session_name TEXT,
  session_dir TEXT,
  last_error TEXT,
  updated_at TEXT NOT NULL,
  raw_json TEXT,
  PRIMARY KEY (source, account_id)
);

CREATE TABLE IF NOT EXISTS chats (
  source TEXT NOT NULL,
  account_id TEXT NOT NULL DEFAULT 'default',
  chat_id INTEGER NOT NULL,
  title TEXT,
  username TEXT,
  kind TEXT,
  updated_at TEXT NOT NULL,
  raw_json TEXT,
  PRIMARY KEY (source, account_id, chat_id)
);

CREATE TABLE IF NOT EXISTS users (
  source TEXT NOT NULL,
  account_id TEXT NOT NULL DEFAULT 'default',
  user_id INTEGER NOT NULL,
  username TEXT,
  display_name TEXT,
  is_bot INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL,
  raw_json TEXT,
  PRIMARY KEY (source, account_id, user_id)
);

CREATE TABLE IF NOT EXISTS origins (
  source TEXT NOT NULL,
  account_id TEXT NOT NULL,
  origin_id INTEGER NOT NULL,
  topic_id INTEGER NOT NULL DEFAULT 0,
  origin_type TEXT NOT NULL,
  parent_origin_id INTEGER,
  title TEXT,
  username TEXT,
  is_forum INTEGER NOT NULL DEFAULT 0,
  important INTEGER NOT NULL DEFAULT 0,
  archived_at TEXT,
  last_message_at TEXT,
  discovered_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  raw_json TEXT,
  PRIMARY KEY (source, account_id, origin_id, topic_id)
);

CREATE TABLE IF NOT EXISTS backup_policies (
  source TEXT NOT NULL,
  account_id TEXT NOT NULL,
  origin_id INTEGER NOT NULL,
  topic_id INTEGER NOT NULL DEFAULT 0,
  enabled INTEGER NOT NULL DEFAULT 0,
  capture_text INTEGER NOT NULL DEFAULT 1,
  capture_media_metadata INTEGER NOT NULL DEFAULT 1,
  download_media INTEGER NOT NULL DEFAULT 0,
  download_stickers INTEGER NOT NULL DEFAULT 0,
  tags TEXT,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (source, account_id, origin_id, topic_id)
);

CREATE TABLE IF NOT EXISTS participants (
  source TEXT NOT NULL,
  account_id TEXT NOT NULL,
  origin_id INTEGER NOT NULL,
  user_id INTEGER NOT NULL,
  username TEXT,
  display_name TEXT,
  is_bot INTEGER NOT NULL DEFAULT 0,
  role TEXT,
  last_seen_at TEXT,
  updated_at TEXT NOT NULL,
  raw_json TEXT,
  PRIMARY KEY (source, account_id, origin_id, user_id)
);

CREATE TABLE IF NOT EXISTS capture_cursors (
  source TEXT NOT NULL,
  account_id TEXT NOT NULL,
  origin_id INTEGER NOT NULL,
  topic_id INTEGER NOT NULL DEFAULT 0,
  last_message_id INTEGER NOT NULL DEFAULT 0,
  history_scanned_through_id INTEGER NOT NULL DEFAULT 0,
  observed_max_message_id INTEGER NOT NULL DEFAULT 0,
  last_message_at TEXT,
  last_backfill_at TEXT,
  backfill_head_message_id INTEGER,
  backfill_status TEXT,
  backfill_error TEXT,
  backfill_count INTEGER,
  updated_at TEXT NOT NULL,
  raw_json TEXT,
  PRIMARY KEY (source, account_id, origin_id, topic_id)
);

CREATE TABLE IF NOT EXISTS messages (
  source TEXT NOT NULL,
  account_id TEXT NOT NULL DEFAULT 'default',
  chat_id INTEGER NOT NULL,
  message_id INTEGER NOT NULL,
  topic_id INTEGER,
  sender_id INTEGER,
  sender_name TEXT,
  sender_username TEXT,
  sent_at TEXT NOT NULL,
  edited_at TEXT,
  ingested_at TEXT NOT NULL,
  deleted_at TEXT,
  text TEXT,
  has_media INTEGER NOT NULL DEFAULT 0,
  media_kind TEXT,
  grouped_id TEXT,
  reply_to_message_id INTEGER,
  forward_from_id TEXT,
  forward_from_name TEXT,
  permalink TEXT,
  reactions_json TEXT,
  raw_json TEXT,
  version INTEGER NOT NULL DEFAULT 1,
  PRIMARY KEY (source, account_id, chat_id, message_id)
);

CREATE TABLE IF NOT EXISTS media_files (
  source TEXT NOT NULL,
  account_id TEXT NOT NULL,
  chat_id INTEGER NOT NULL,
  message_id INTEGER NOT NULL,
  file_index INTEGER NOT NULL DEFAULT 0,
  file_path TEXT NOT NULL,
  media_kind TEXT,
  mime_type TEXT,
  file_size INTEGER,
  downloaded_at TEXT NOT NULL,
  raw_json TEXT,
  PRIMARY KEY (source, account_id, chat_id, message_id, file_index)
);

CREATE TABLE IF NOT EXISTS operation_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  source TEXT NOT NULL,
  account_id TEXT NOT NULL,
  operation TEXT NOT NULL,
  status TEXT NOT NULL,
  subject_type TEXT,
  subject_id TEXT,
  error_code TEXT,
  message TEXT,
  retry_after INTEGER,
  occurred_at TEXT NOT NULL,
  raw_json TEXT
);

CREATE TABLE IF NOT EXISTS daily_package_schedule (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  enabled INTEGER NOT NULL DEFAULT 0,
  time_of_day TEXT NOT NULL DEFAULT '08:00',
  timezone TEXT NOT NULL DEFAULT 'Asia/Tokyo',
  scope_json TEXT,
  system_manager TEXT NOT NULL DEFAULT 'systemd-user',
  installed INTEGER NOT NULL DEFAULT 0,
  last_installed_at TEXT,
  last_error TEXT,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS daily_summary_delivery (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  enabled INTEGER NOT NULL DEFAULT 0 CHECK (enabled IN (0, 1)),
  account_id TEXT,
  origin_id INTEGER,
  topic_id INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL,
  CHECK (enabled = 0 OR (account_id IS NOT NULL AND account_id != '' AND origin_id IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS daily_package_runs (
  run_id TEXT PRIMARY KEY,
  status TEXT NOT NULL,
  date TEXT NOT NULL,
  timezone TEXT NOT NULL,
  scope_json TEXT,
  output_dir TEXT,
  package_json_path TEXT,
  package_md_path TEXT,
  origin_count INTEGER NOT NULL DEFAULT 0,
  message_count INTEGER NOT NULL DEFAULT 0,
  media_count INTEGER NOT NULL DEFAULT 0,
  important_origin_count INTEGER NOT NULL DEFAULT 0,
  progress_total INTEGER NOT NULL DEFAULT 0,
  progress_current INTEGER NOT NULL DEFAULT 0,
  progress_label TEXT,
  progress_json TEXT,
  error TEXT,
  started_at TEXT NOT NULL,
  finished_at TEXT
);

CREATE TABLE IF NOT EXISTS daily_summary_runs (
  run_id TEXT PRIMARY KEY,
  status TEXT NOT NULL,
  package_run_id TEXT,
  date TEXT,
  timezone TEXT,
  scope_json TEXT,
  output_dir TEXT,
  summary_path TEXT,
  provider TEXT,
  origin_count INTEGER NOT NULL DEFAULT 0,
  group_count INTEGER NOT NULL DEFAULT 0,
  image_count INTEGER NOT NULL DEFAULT 0,
  progress_total INTEGER NOT NULL DEFAULT 0,
  progress_current INTEGER NOT NULL DEFAULT 0,
  progress_label TEXT,
  progress_json TEXT,
  error TEXT,
  started_at TEXT NOT NULL,
  finished_at TEXT
);

CREATE TABLE IF NOT EXISTS daily_summary_jobs (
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
  request_json TEXT,
  dedupe_key TEXT,
  worker_id TEXT,
  lease_until TEXT,
  heartbeat_at TEXT,
  attempt INTEGER NOT NULL DEFAULT 0,
  retry_at TEXT,
  retry_count INTEGER NOT NULL DEFAULT 0,
  cancel_requested_at TEXT,
  error TEXT,
  started_at TEXT NOT NULL,
  finished_at TEXT,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS delivery_outbox (
  outbox_id TEXT PRIMARY KEY,
  summary_run_id TEXT NOT NULL,
  job_id TEXT,
  account_id TEXT NOT NULL,
  origin_id INTEGER NOT NULL,
  topic_id INTEGER NOT NULL DEFAULT 0,
  content_kind TEXT NOT NULL DEFAULT 'summary',
  chunk_index INTEGER NOT NULL,
  chunk_count INTEGER NOT NULL,
  content TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0,
  claim_token INTEGER NOT NULL DEFAULT 0,
  send_random_id INTEGER,
  message_id INTEGER,
  last_error TEXT,
  next_attempt_at TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  sent_at TEXT,
  UNIQUE(summary_run_id, account_id, origin_id, topic_id, content_kind, chunk_index)
);

CREATE TABLE IF NOT EXISTS daily_summary_records (
  summary_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  package_run_id TEXT,
  date TEXT,
  timezone TEXT,
  scope_json TEXT,
  tags_json TEXT,
  tags_csv TEXT,
  important INTEGER NOT NULL DEFAULT 0,
  record_type TEXT NOT NULL DEFAULT 'summary',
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

CREATE TABLE IF NOT EXISTS daily_message_points (
  point_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  package_run_id TEXT NOT NULL,
  date TEXT NOT NULL,
  timezone TEXT NOT NULL,
  source TEXT NOT NULL DEFAULT 'telegram',
  account_id TEXT NOT NULL,
  origin_id INTEGER NOT NULL,
  topic_id INTEGER NOT NULL DEFAULT 0,
  origin_title TEXT,
  message_id INTEGER,
  occurred_at TEXT NOT NULL,
  tags_json TEXT NOT NULL DEFAULT '[]',
  tags_csv TEXT,
  content TEXT NOT NULL CHECK (length(trim(content)) > 0),
  telegram_deeplink TEXT,
  permalink TEXT,
  importance_score INTEGER NOT NULL DEFAULT 3 CHECK (importance_score BETWEEN 1 AND 5),
  importance_reason TEXT,
  origin_important INTEGER NOT NULL DEFAULT 0 CHECK (origin_important IN (0, 1)),
  source_refs_json TEXT NOT NULL DEFAULT '[]',
  provider TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  source TEXT NOT NULL,
  account_id TEXT NOT NULL DEFAULT 'default',
  event_type TEXT NOT NULL,
  chat_id INTEGER NOT NULL,
  message_id INTEGER,
  event_at TEXT NOT NULL,
  payload_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS media_download_jobs (
  job_id TEXT PRIMARY KEY,
  source TEXT NOT NULL DEFAULT 'telegram',
  account_id TEXT NOT NULL,
  chat_id INTEGER NOT NULL,
  message_id INTEGER NOT NULL,
  topic_id INTEGER NOT NULL DEFAULT 0,
  media_kind TEXT,
  is_sticker_like INTEGER NOT NULL DEFAULT 0,
  replace_existing INTEGER NOT NULL DEFAULT 0,
  target_edited_at TEXT,
  pending_file_path TEXT,
  status TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 8,
  claim_token INTEGER NOT NULL DEFAULT 0,
  next_attempt_at TEXT,
  last_error TEXT,
  error_code TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  completed_at TEXT,
  UNIQUE(source, account_id, chat_id, message_id)
);

CREATE INDEX IF NOT EXISTS idx_origins_account_type ON origins(source, account_id, origin_type);
CREATE INDEX IF NOT EXISTS idx_capture_cursors_account ON capture_cursors(source, account_id, origin_id);
CREATE INDEX IF NOT EXISTS idx_media_files_message ON media_files(source, account_id, chat_id, message_id);
CREATE INDEX IF NOT EXISTS idx_media_files_downloaded ON media_files(downloaded_at);
CREATE INDEX IF NOT EXISTS idx_media_files_file_path ON media_files(file_path);
CREATE INDEX IF NOT EXISTS idx_media_download_jobs_claim ON media_download_jobs(source, account_id, status, next_attempt_at, created_at);
CREATE INDEX IF NOT EXISTS idx_media_download_jobs_status ON media_download_jobs(status);
CREATE INDEX IF NOT EXISTS idx_media_download_jobs_downloading
ON media_download_jobs(source, account_id, updated_at)
WHERE status = 'downloading';
CREATE INDEX IF NOT EXISTS idx_media_download_jobs_pending_path
ON media_download_jobs(pending_file_path)
WHERE pending_file_path IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_operation_events_account ON operation_events(source, account_id, occurred_at);
CREATE INDEX IF NOT EXISTS idx_operation_events_status ON operation_events(status, error_code);
CREATE INDEX IF NOT EXISTS idx_backup_policies_enabled ON backup_policies(enabled);
CREATE INDEX IF NOT EXISTS idx_participants_account_origin ON participants(source, account_id, origin_id);
CREATE INDEX IF NOT EXISTS idx_daily_package_runs_date ON daily_package_runs(date, started_at);
CREATE INDEX IF NOT EXISTS idx_daily_summary_runs_package ON daily_summary_runs(package_run_id, started_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_daily_summary_jobs_active_dedupe
ON daily_summary_jobs(dedupe_key)
WHERE dedupe_key IS NOT NULL
  AND status IN ('queued', 'running', 'cancel_requested');
CREATE INDEX IF NOT EXISTS idx_daily_summary_jobs_claim ON daily_summary_jobs(status, retry_at, lease_until, started_at);
CREATE INDEX IF NOT EXISTS idx_delivery_outbox_pending ON delivery_outbox(status, next_attempt_at, created_at);
CREATE INDEX IF NOT EXISTS idx_daily_summary_records_date ON daily_summary_records(date, created_at);
CREATE INDEX IF NOT EXISTS idx_daily_summary_records_package ON daily_summary_records(package_run_id, created_at);
CREATE INDEX IF NOT EXISTS idx_daily_summary_records_important ON daily_summary_records(important, created_at);
CREATE INDEX IF NOT EXISTS idx_daily_summary_records_type_date ON daily_summary_records(record_type, date, created_at);
CREATE INDEX IF NOT EXISTS idx_daily_message_points_run ON daily_message_points(run_id, occurred_at, point_id);
CREATE INDEX IF NOT EXISTS idx_daily_message_points_lookup ON daily_message_points(date, source, account_id, origin_id, topic_id, occurred_at);
CREATE INDEX IF NOT EXISTS idx_daily_message_points_importance ON daily_message_points(date, importance_score, occurred_at);
CREATE INDEX IF NOT EXISTS idx_events_seq ON events(seq);
CREATE INDEX IF NOT EXISTS idx_events_chat_msg ON events(source, account_id, chat_id, message_id);
CREATE INDEX IF NOT EXISTS idx_messages_sent_at ON messages(sent_at);
CREATE INDEX IF NOT EXISTS idx_messages_sender ON messages(source, account_id, sender_id);
CREATE INDEX IF NOT EXISTS idx_messages_deleted ON messages(deleted_at);

CREATE VIRTUAL TABLE IF NOT EXISTS message_fts USING fts5(
  text,
  sender_name,
  content='messages',
  content_rowid='rowid'
);

CREATE TRIGGER IF NOT EXISTS messages_ai AFTER INSERT ON messages BEGIN
  INSERT INTO message_fts(rowid, text, sender_name)
  VALUES (new.rowid, COALESCE(new.text, ''), COALESCE(new.sender_name, ''));
END;

CREATE TRIGGER IF NOT EXISTS messages_ad AFTER DELETE ON messages BEGIN
  INSERT INTO message_fts(message_fts, rowid, text, sender_name)
  VALUES ('delete', old.rowid, COALESCE(old.text, ''), COALESCE(old.sender_name, ''));
END;

CREATE TRIGGER IF NOT EXISTS messages_au AFTER UPDATE ON messages
WHEN old.text IS NOT new.text OR old.sender_name IS NOT new.sender_name
BEGIN
  INSERT INTO message_fts(message_fts, rowid, text, sender_name)
  VALUES ('delete', old.rowid, COALESCE(old.text, ''), COALESCE(old.sender_name, ''));
  INSERT INTO message_fts(rowid, text, sender_name)
  VALUES (new.rowid, COALESCE(new.text, ''), COALESCE(new.sender_name, ''));
END;

CREATE TRIGGER IF NOT EXISTS daily_summary_jobs_validate_insert
BEFORE INSERT ON daily_summary_jobs
WHEN NEW.status NOT IN ('queued', 'running', 'cancel_requested', 'completed', 'failed', 'canceled')
  OR NEW.progress_total < 0
  OR NEW.progress_current < 0
  OR (NEW.progress_total > 0 AND NEW.progress_current > NEW.progress_total)
  OR NEW.attempt < 0
BEGIN
  SELECT RAISE(ABORT, 'invalid daily summary job state');
END;

CREATE TRIGGER IF NOT EXISTS daily_summary_jobs_validate_update
BEFORE UPDATE ON daily_summary_jobs
WHEN NEW.status NOT IN ('queued', 'running', 'cancel_requested', 'completed', 'failed', 'canceled')
  OR NEW.progress_total < 0
  OR NEW.progress_current < 0
  OR (NEW.progress_total > 0 AND NEW.progress_current > NEW.progress_total)
  OR NEW.attempt < 0
BEGIN
  SELECT RAISE(ABORT, 'invalid daily summary job state');
END;

CREATE TRIGGER IF NOT EXISTS delivery_outbox_validate_insert
BEFORE INSERT ON delivery_outbox
WHEN NEW.status NOT IN ('pending', 'sending', 'retry', 'sent', 'failed')
  OR length(trim(COALESCE(NEW.content_kind, ''))) = 0
  OR NEW.chunk_index <= 0
  OR NEW.chunk_count <= 0
  OR NEW.chunk_index > NEW.chunk_count
  OR NEW.attempts < 0
  OR NEW.claim_token < 0
BEGIN
  SELECT RAISE(ABORT, 'invalid delivery outbox state');
END;

CREATE TRIGGER IF NOT EXISTS delivery_outbox_validate_update
BEFORE UPDATE ON delivery_outbox
WHEN NEW.status NOT IN ('pending', 'sending', 'retry', 'sent', 'failed')
  OR length(trim(COALESCE(NEW.content_kind, ''))) = 0
  OR NEW.chunk_index <= 0
  OR NEW.chunk_count <= 0
  OR NEW.chunk_index > NEW.chunk_count
  OR NEW.attempts < 0
  OR NEW.claim_token < 0
BEGIN
  SELECT RAISE(ABORT, 'invalid delivery outbox state');
END;

CREATE TRIGGER IF NOT EXISTS media_download_jobs_validate_insert
BEFORE INSERT ON media_download_jobs
WHEN NEW.status NOT IN ('pending', 'downloading', 'retry', 'completed', 'failed', 'canceled')
  OR NEW.attempts < 0
  OR NEW.max_attempts <= 0
  OR NEW.claim_token < 0
  OR NEW.is_sticker_like NOT IN (0, 1)
  OR NEW.replace_existing NOT IN (0, 1)
BEGIN
  SELECT RAISE(ABORT, 'invalid media download job state');
END;

CREATE TRIGGER IF NOT EXISTS media_download_jobs_validate_update
BEFORE UPDATE ON media_download_jobs
WHEN NEW.status NOT IN ('pending', 'downloading', 'retry', 'completed', 'failed', 'canceled')
  OR NEW.attempts < 0
  OR NEW.max_attempts <= 0
  OR NEW.claim_token < 0
  OR NEW.is_sticker_like NOT IN (0, 1)
  OR NEW.replace_existing NOT IN (0, 1)
BEGIN
  SELECT RAISE(ABORT, 'invalid media download job state');
END;
"""


def _build_v22_database(db_path: Path | str) -> sqlite3.Connection:
    """Materialize an immutable, self-contained Schema v22 SQLite database."""
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    if str(db_path) != ":memory:":
        conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA foreign_keys = ON")
    conn.executescript(_V22_SCHEMA_SQL)
    conn.execute("PRAGMA user_version = 22")
    conn.execute(
        "INSERT INTO meta(key, value) VALUES('schema_version', '22') "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value"
    )
    conn.execute(
        "INSERT INTO meta(key, value) VALUES('database_id', 'db_v22_fixture') "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value"
    )
    conn.commit()
    return conn


class Document:
    def __init__(self, size: int | None = None, attributes: list[object] | None = None) -> None:
        self.size = size
        self.attributes = list(attributes or [])


class PhotoSize:
    def __init__(self, size: int) -> None:
        self.size = size


class Photo:
    def __init__(self, size: int) -> None:
        self.sizes = [PhotoSize(size)]


class WebPage:
    def __init__(self, *, photo: Photo | None = None, document: Document | None = None) -> None:
        self.photo = photo
        self.document = document


class MessageMediaWebPage:
    def __init__(self, webpage: WebPage) -> None:
        self.webpage = webpage


class MessageMediaDocument:
    def __init__(self, size: int | None = None) -> None:
        self.document = Document(size=size)


class MessageMediaPoll:
    pass


class _FakeFileInfo:
    def __init__(self, size: int | None) -> None:
        self.size = size


class _FakeEntity:
    def __init__(self, **kwargs: object) -> None:
        self.__dict__.update(kwargs)

    def to_dict(self) -> dict[str, object]:
        return dict(self.__dict__)


class _FakeTelegramMessage:
    def __init__(
        self,
        message_id: int,
        chat_id: int,
        *,
        text: str = "hello",
        media: object | None = None,
        file: object | None = None,
        edit_date: datetime | None = None,
        payload_bytes: bytes = b"small-media",
        support_progress: bool = True,
        stream_reported_size: int | None = None,
    ) -> None:
        self.id = message_id
        self.chat_id = chat_id
        self.sender_id = 42
        self.date = datetime(2026, 12, 18, 1, 0, tzinfo=timezone.utc)
        self.edit_date = edit_date
        self.text = text
        self.media = media
        self.file = file
        self.grouped_id = None
        self.reply_to_msg_id = None
        self.reply_to = None
        self.fwd_from = None
        self.reactions = None
        self._payload_bytes = payload_bytes
        self._support_progress = support_progress
        self._stream_reported_size = stream_reported_size
        self.download_calls = 0

        if not support_progress:
            self.download_media = self._download_without_progress  # type: ignore[method-assign]

    async def get_sender(self) -> _FakeEntity:
        return _FakeEntity(id=42, username="alice", first_name="Alice", last_name="", bot=False)

    async def get_chat(self) -> _FakeEntity:
        return _FakeEntity(id=self.chat_id, title="Test Origin", username="testorigin")

    async def _download_without_progress(self, file: str) -> str:
        self.download_calls += 1
        target = Path(file) / f"msg_{self.id}.bin"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(self._payload_bytes)
        return str(target)

    async def download_media(self, file: str, progress_callback=None) -> str:
        self.download_calls += 1
        total = self._stream_reported_size if self._stream_reported_size is not None else len(self._payload_bytes)
        if progress_callback is not None:
            progress_callback(min(len(self._payload_bytes), total), total)
        target = Path(file) / f"msg_{self.id}.bin"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(self._payload_bytes)
        return str(target)

    def to_dict(self) -> dict[str, object]:
        return {"id": self.id, "chat_id": self.chat_id, "text": self.text}


class _FakeMediaClient:
    def __init__(self, messages_by_key: dict[tuple[int, int], object]) -> None:
        self.messages_by_key = messages_by_key

    def is_connected(self) -> bool:
        return True

    async def get_messages(self, chat_id: int, ids: int | None = None, **kwargs: object) -> object:
        if ids is not None:
            return self.messages_by_key.get((int(chat_id), int(ids)))
        return []


class SchemaV23AndStorageOptimizationTest(unittest.TestCase):
    def _write_config(self, root: Path, *, max_file_size_mb: int | None = None) -> Path:
        media_block = ""
        if max_file_size_mb is not None:
            media_block = f"\n  media_download:\n    max_file_size_mb: {max_file_size_mb}\n"
        cfg_path = root / "config.yml"
        cfg_path.write_text(
            f"""
storage:
  data_dir: "{root}"
  database: "{root / 'archive.db'}"
  raw_json_retention_days: 7
telegram:
  api_id: 12345
  api_hash: "testhash"{media_block}
logging:
  level: WARNING
  file: null
daily:
  output_dir: "{root / 'daily-packages'}"
""",
            encoding="utf-8",
        )
        return cfg_path

    def test_v22_to_v23_phased_migration_resumability_import_provenance_and_memory_init(self) -> None:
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

    def test_raw_json_gating_three_stage_cap_webpage_precedence_and_safe_supersede(self) -> None:
        with self.assertRaises(ValueError):
            MediaDownloadConfig(max_file_size_mb=0)
        with self.assertRaises(ValueError):
            MediaDownloadConfig(max_file_size_mb=-10)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bad_cfg = self._write_config(root, max_file_size_mb=0)
            with self.assertRaises(ValueError):
                load_config(bad_cfg)

            store = ArchiveStore(root / "archive.db")
            store.initialize()
            try:
                store.upsert_account(AccountRecord(source=SOURCE_TELEGRAM, account_id="main", display_name="Main"))
                store.upsert_origin(
                    OriginRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="main",
                        origin_id=-1009,
                        topic_id=0,
                        origin_type="channel",
                        title="Media Channel",
                    )
                )
                store.set_backup_policy(
                    BackupPolicyRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="main",
                        origin_id=-1009,
                        topic_id=0,
                        enabled=True,
                        capture_text=True,
                        capture_media_metadata=True,
                        download_media=True,
                    )
                )

                u_rec = _user_record("main", _FakeEntity(id=42, username="alice", first_name="Alice", bot=False))
                self.assertIsNone(u_rec.raw_json)

                messages_by_key: dict[tuple[int, int], object] = {}
                service = TelegramArchiveService(
                    TelegramAccountConfig(account_id="main", api_id=1, api_hash="h", session_name="s"),
                    store,
                    backfill=BackfillConfig(enabled=False),
                    media_download=MediaDownloadConfig(max_file_size_mb=1),  # 1 MiB = 1,048,576 bytes
                )
                service.client = _FakeMediaClient(messages_by_key)

                async def _exercise() -> None:
                    # A) Plain-text message -> raw_json is None
                    m_plain = _FakeTelegramMessage(1, -1009, text="just text", media=None)
                    await service._store_message(m_plain, "new")
                    stored_plain = store.get_message(SOURCE_TELEGRAM, "main", -1009, 1)
                    assert stored_plain is not None
                    self.assertIsNone(stored_plain["raw_json"])
                    self.assertFalse(stored_plain["has_media"])

                    # B) Poll (non-downloadable media) with capture_media_metadata=True -> raw_json kept
                    m_poll = _FakeTelegramMessage(2, -1009, text="vote", media=MessageMediaPoll())
                    await service._store_message(m_poll, "new")
                    stored_poll = store.get_message(SOURCE_TELEGRAM, "main", -1009, 2)
                    assert stored_poll is not None
                    self.assertTrue(stored_poll["has_media"])
                    self.assertIsNotNone(stored_poll["raw_json"])

                    # C) capture_media_metadata=False, download_media=True -> raw_json stays None
                    store.set_backup_policy(
                        BackupPolicyRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="main",
                            origin_id=-1009,
                            topic_id=0,
                            enabled=True,
                            capture_text=True,
                            capture_media_metadata=False,
                            download_media=True,
                        )
                    )
                    m_nometa = _FakeTelegramMessage(3, -1009, text="media without meta", media=MessageMediaDocument(size=128))
                    messages_by_key[(-1009, 3)] = m_nometa
                    await service._store_message(m_nometa, "new")
                    stored_nometa = store.get_message(SOURCE_TELEGRAM, "main", -1009, 3)
                    assert stored_nometa is not None
                    self.assertTrue(stored_nometa["has_media"])
                    self.assertIsNone(stored_nometa["raw_json"])
                    await service.process_pending_media_downloads()
                    self.assertEqual(len(store.list_media_files(account_id="main", chat_id=-1009, message_id=3)), 1)

                    store.set_backup_policy(
                        BackupPolicyRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="main",
                            origin_id=-1009,
                            topic_id=0,
                            enabled=True,
                            capture_text=True,
                            capture_media_metadata=True,
                            download_media=True,
                        )
                    )

                    # Stage 1 (Enqueue-time skip): known size > 1 MiB
                    m_stage1 = _FakeTelegramMessage(
                        10,
                        -1009,
                        text="huge video",
                        media=MessageMediaDocument(size=5 * 1024 * 1024),
                    )
                    messages_by_key[(-1009, 10)] = m_stage1
                    await service._store_message(m_stage1, "new")
                    await service.process_pending_media_downloads()
                    self.assertEqual(m_stage1.download_calls, 0)
                    j10 = store._conn.execute(
                        "SELECT status, error_code FROM media_download_jobs WHERE message_id = 10"
                    ).fetchone()
                    self.assertEqual((j10["status"], j10["error_code"]), ("canceled", "media_too_large"))

                    # Stage 1b (MessageMediaWebPage precedence): small preview photo (10 KiB via message.file/webpage.photo)
                    # + oversized webpage.document (5 MiB) -> must resolve webpage.document first and skip at enqueue!
                    m_web_oversized_doc = _FakeTelegramMessage(
                        100,
                        -1009,
                        text="webpage with huge doc",
                        media=MessageMediaWebPage(
                            WebPage(photo=Photo(10 * 1024), document=Document(size=5 * 1024 * 1024))
                        ),
                        file=_FakeFileInfo(10 * 1024),
                    )
                    messages_by_key[(-1009, 100)] = m_web_oversized_doc
                    await service._store_message(m_web_oversized_doc, "new")
                    await service.process_pending_media_downloads()
                    self.assertEqual(m_web_oversized_doc.download_calls, 0)
                    j100 = store._conn.execute(
                        "SELECT status, error_code FROM media_download_jobs WHERE message_id = 100"
                    ).fetchone()
                    self.assertEqual((j100["status"], j100["error_code"]), ("canceled", "media_too_large"))

                    # Stage 2a (Worker refresh size check): unknown at enqueue, >1 MiB on refreshed message
                    m_stage2a_initial = _FakeTelegramMessage(11, -1009, media=MessageMediaDocument(size=None))
                    m_stage2a_refreshed = _FakeTelegramMessage(
                        11,
                        -1009,
                        media=MessageMediaDocument(size=2 * 1024 * 1024),
                    )
                    messages_by_key[(-1009, 11)] = m_stage2a_refreshed
                    await service._store_message(m_stage2a_initial, "new")
                    await service.process_pending_media_downloads()
                    self.assertEqual(m_stage2a_refreshed.download_calls, 0)
                    j11 = store._conn.execute(
                        "SELECT status, error_code FROM media_download_jobs WHERE message_id = 11"
                    ).fetchone()
                    self.assertEqual((j11["status"], j11["error_code"]), ("canceled", "media_too_large"))

                    # Stage 2b (Streaming progress_callback abort)
                    m_stage2b = _FakeTelegramMessage(
                        12,
                        -1009,
                        media=MessageMediaDocument(size=None),
                        payload_bytes=b"abc",
                        support_progress=True,
                        stream_reported_size=3 * 1024 * 1024,
                    )
                    messages_by_key[(-1009, 12)] = m_stage2b
                    await service._store_message(m_stage2b, "new")
                    await service.process_pending_media_downloads()
                    self.assertEqual(m_stage2b.download_calls, 1)
                    j12 = store._conn.execute(
                        "SELECT status, error_code FROM media_download_jobs WHERE message_id = 12"
                    ).fetchone()
                    self.assertEqual((j12["status"], j12["error_code"]), ("canceled", "media_too_large"))
                    self.assertEqual(store.list_media_files(account_id="main", chat_id=-1009, message_id=12), [])

                    # Stage 3 (Post-download staged file stat > max_bytes when progress_callback unsupported)
                    m_stage3 = _FakeTelegramMessage(
                        13,
                        -1009,
                        media=MessageMediaDocument(size=None),
                        payload_bytes=b"x" * (1024 * 1024 + 64),
                        support_progress=False,
                    )
                    messages_by_key[(-1009, 13)] = m_stage3
                    await service._store_message(m_stage3, "new")
                    await service.process_pending_media_downloads()
                    self.assertEqual(m_stage3.download_calls, 1)
                    j13 = store._conn.execute(
                        "SELECT status, error_code FROM media_download_jobs WHERE message_id = 13"
                    ).fetchone()
                    self.assertEqual((j13["status"], j13["error_code"]), ("canceled", "media_too_large"))
                    self.assertEqual(store.list_media_files(account_id="main", chat_id=-1009, message_id=13), [])

                    # Edit Supersede (Stage 1 enqueue-time): v1 small file -> v2 edited to >1 MiB -> v1 unlinked
                    m_edit_v1 = _FakeTelegramMessage(
                        14,
                        -1009,
                        text="v1 small attachment",
                        media=MessageMediaDocument(size=32),
                        payload_bytes=b"v1-small-file-content",
                    )
                    messages_by_key[(-1009, 14)] = m_edit_v1
                    await service._store_message(m_edit_v1, "new")
                    await service.process_pending_media_downloads()
                    v1_files = store.list_media_files(account_id="main", chat_id=-1009, message_id=14)
                    self.assertEqual(len(v1_files), 1)
                    v1_disk_path = Path(v1_files[0]["file_path"])
                    self.assertTrue(v1_disk_path.is_file())

                    # First test transactional rollback safety: if an error happens before COMMIT during edit,
                    # v1_disk_path MUST remain intact on disk and in media_files!
                    m_edit_v2 = _FakeTelegramMessage(
                        14,
                        -1009,
                        text="v2 replaced with 50MB attachment",
                        media=MessageMediaDocument(size=50 * 1024 * 1024),
                        edit_date=datetime(2026, 12, 18, 2, 0, tzinfo=timezone.utc),
                    )
                    messages_by_key[(-1009, 14)] = m_edit_v2
                    with mock.patch.object(store, "_upsert_chat_unlocked", side_effect=RuntimeError("boom pre-commit")):
                        with self.assertRaisesRegex(RuntimeError, "boom pre-commit"):
                            await service._store_message(m_edit_v2, "edit")
                    self.assertTrue(v1_disk_path.is_file())
                    self.assertEqual(len(store.list_media_files(account_id="main", chat_id=-1009, message_id=14)), 1)

                    # Now succeed commit -> v1 unlinked post-commit!
                    await service._store_message(m_edit_v2, "edit")
                    self.assertEqual(store.list_media_files(account_id="main", chat_id=-1009, message_id=14), [])
                    self.assertFalse(v1_disk_path.exists())

                    # Edit Supersede (Worker Stage 2a cancel_media_download_job): must advance event_seq on media removal!
                    m_w_v1 = _FakeTelegramMessage(15, -1009, media=MessageMediaDocument(size=32), payload_bytes=b"w-v1")
                    messages_by_key[(-1009, 15)] = m_w_v1
                    await service._store_message(m_w_v1, "new")
                    await service.process_pending_media_downloads()
                    w_v1_path = Path(store.list_media_files(account_id="main", chat_id=-1009, message_id=15)[0]["file_path"])
                    self.assertTrue(w_v1_path.is_file())

                    # Edit arrives with unknown size (so job is enqueued and edit event_seq emitted),
                    # then worker refreshes message and discovers 10 MiB > 1 MiB cap -> cancels & removes old media!
                    m_w_v2_enqueue = _FakeTelegramMessage(
                        15,
                        -1009,
                        text="edited unknown size",
                        media=MessageMediaDocument(size=None),
                        edit_date=datetime(2026, 12, 18, 2, 10, tzinfo=timezone.utc),
                    )
                    m_w_v2_refreshed = _FakeTelegramMessage(
                        15,
                        -1009,
                        text="edited unknown size",
                        media=MessageMediaDocument(size=10 * 1024 * 1024),
                        edit_date=datetime(2026, 12, 18, 2, 10, tzinfo=timezone.utc),
                    )
                    messages_by_key[(-1009, 15)] = m_w_v2_refreshed
                    await service._store_message(m_w_v2_enqueue, "edit")
                    seq_after_edit_enqueue = store.state()["last_event_seq"]
                    await service.process_pending_media_downloads()
                    seq_after_worker_cancel = store.state()["last_event_seq"]
                    self.assertGreater(seq_after_worker_cancel, seq_after_edit_enqueue)
                    self.assertEqual(store.list_media_files(account_id="main", chat_id=-1009, message_id=15), [])
                    self.assertFalse(w_v1_path.exists())
                    synced_after_edit = store.list_messages_after(after_event_seq=seq_after_edit_enqueue)["items"]
                    self.assertEqual(len(synced_after_edit), 1)
                    self.assertEqual(synced_after_edit[0]["message_id"], 15)
                    self.assertEqual(synced_after_edit[0]["event_seq"], seq_after_worker_cancel)

                    # Policy-disabled edit MUST NOT delete previously archived media when Telegram still has media!
                    m_pol_v1 = _FakeTelegramMessage(16, -1009, media=MessageMediaDocument(size=32), payload_bytes=b"pol-v1")
                    messages_by_key[(-1009, 16)] = m_pol_v1
                    await service._store_message(m_pol_v1, "new")
                    await service.process_pending_media_downloads()
                    pol_path = Path(store.list_media_files(account_id="main", chat_id=-1009, message_id=16)[0]["file_path"])
                    self.assertTrue(pol_path.is_file())

                    store.set_backup_policy(
                        BackupPolicyRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="main",
                            origin_id=-1009,
                            topic_id=0,
                            enabled=True,
                            capture_text=True,
                            capture_media_metadata=False,
                            download_media=False,
                        )
                    )
                    m_pol_v2 = _FakeTelegramMessage(
                        16,
                        -1009,
                        text="caption edited after disabling media capture",
                        media=MessageMediaDocument(size=32),
                        edit_date=datetime(2026, 12, 18, 2, 20, tzinfo=timezone.utc),
                    )
                    await service._store_message(m_pol_v2, "edit")
                    self.assertEqual(len(store.list_media_files(account_id="main", chat_id=-1009, message_id=16)), 1)
                    self.assertTrue(pol_path.is_file())

                    # Retained package.json protection on supersede: old file retired from media_files MUST stay on disk
                    # if referenced by a retained daily package.json!
                    store.set_backup_policy(
                        BackupPolicyRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="main",
                            origin_id=-1009,
                            topic_id=0,
                            enabled=True,
                            capture_text=True,
                            capture_media_metadata=True,
                            download_media=True,
                        )
                    )
                    m_pkg_v1 = _FakeTelegramMessage(17, -1009, media=MessageMediaDocument(size=32), payload_bytes=b"pkg-v1")
                    messages_by_key[(-1009, 17)] = m_pkg_v1
                    await service._store_message(m_pkg_v1, "new")
                    await service.process_pending_media_downloads()
                    pkg_v1_path = Path(store.list_media_files(account_id="main", chat_id=-1009, message_id=17)[0]["file_path"])
                    pkg_dir = root / "daily-packages" / "2026-12-18" / "pkg_active_ref"
                    pkg_dir.mkdir(parents=True, exist_ok=True)
                    (pkg_dir / "package.json").write_text(
                        json.dumps(
                            {"important_origins": [{"messages": [{"media_files": [{"file_path": str(pkg_v1_path)}]}]}]}
                        ),
                        encoding="utf-8",
                    )
                    m_pkg_v2 = _FakeTelegramMessage(
                        17,
                        -1009,
                        text="edited to huge file while v1 is in retained package.json",
                        media=MessageMediaDocument(size=20 * 1024 * 1024),
                        edit_date=datetime(2026, 12, 18, 2, 30, tzinfo=timezone.utc),
                    )
                    await service._store_message(m_pkg_v2, "edit")
                    self.assertEqual(store.list_media_files(account_id="main", chat_id=-1009, message_id=17), [])
                    self.assertTrue(pkg_v1_path.is_file())

                asyncio.run(_exercise())

                window_msgs = store.list_messages_for_origin_window(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    origin_id=-1009,
                    topic_id=0,
                    window_start="2026-12-18T00:00:00+00:00",
                    window_end="2026-12-18T23:59:59+00:00",
                )
                self.assertGreaterEqual(len(window_msgs), 5)
            finally:
                store.close()

    def test_daily_packages_cleanup_v22_dry_runs_reconstruction_and_toctou_fencing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg_path = self._write_config(root)
            (root / "media").mkdir(parents=True, exist_ok=True)

            # 1) Verify maintenance dry-runs and --no-upgrade on a Schema v22 DB NEVER migrate to v23 or sync accounts!
            v22_conn = _build_v22_database(root / "archive.db")
            v22_conn.close()
            self.assertEqual(cli_main(["--config", str(cfg_path), "cleanup-media"]), 0)
            self.assertEqual(cli_main(["--config", str(cfg_path), "cleanup-raw-json", "--dry-run"]), 0)
            self.assertEqual(
                cli_main(["--config", str(cfg_path), "cleanup-daily-packages", "--no-upgrade", "--retention-days", "14"]),
                0,
            )
            chk_conn = sqlite3.connect(str(root / "archive.db"))
            self.assertEqual(chk_conn.execute("PRAGMA user_version").fetchone()[0], 22)
            self.assertIsNotNone(
                chk_conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='events'").fetchone()
            )
            self.assertEqual(chk_conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0], 0)
            chk_conn.close()

            # Now initialize v23 store and test full daily-packages lifecycle
            config = load_config(cfg_path)
            store = ArchiveStore(config.storage.database)
            store.initialize()
            try:
                daily_root = root / "daily-packages"

                def _seed_pkg(
                    pkg_id: str,
                    sum_id: str,
                    *,
                    pkg_date: str,
                    finished_at: str,
                    attempt_subdir: bool = False,
                    important_count: int = 0,
                    include_important_record: bool = False,
                    include_point_record: bool = True,
                    active_job: bool = False,
                    active_outbox: bool = False,
                ) -> Path:
                    pkg_base = daily_root / pkg_date / pkg_id
                    out_dir = pkg_base / "attempt-2" if attempt_subdir else pkg_base
                    out_dir.mkdir(parents=True, exist_ok=True)
                    pkg_json = out_dir / "package.json"
                    pkg_md = out_dir / "package.md"
                    sum_md = out_dir / "summaries" / sum_id / "summary.md"
                    sum_md.parent.mkdir(parents=True, exist_ok=True)
                    pkg_json.write_text('{"run_id":"' + pkg_id + '"}', encoding="utf-8")
                    pkg_md.write_text("# Package\n", encoding="utf-8")
                    imp_body = "# Important\n\nKey alpha update."
                    pt_body = "# Points\n\n- Point 1"
                    combined = format_combined_daily_summary(
                        important_content=imp_body if include_important_record else NO_IMPORTANT_DAILY_SUMMARY_MD,
                        point_content=pt_body,
                    )
                    sum_md.write_text(combined, encoding="utf-8")

                    store.upsert_daily_package_run(
                        DailyPackageRunRecord(
                            run_id=pkg_id,
                            status="completed",
                            date=pkg_date,
                            timezone="UTC",
                            output_dir=str(out_dir),
                            package_json_path=str(pkg_json),
                            package_md_path=str(pkg_md),
                            important_origin_count=important_count,
                            started_at=finished_at,
                            finished_at=finished_at,
                        )
                    )
                    store.upsert_daily_summary_run(
                        DailySummaryRunRecord(
                            run_id=sum_id,
                            status="completed",
                            package_run_id=pkg_id,
                            date=pkg_date,
                            timezone="UTC",
                            output_dir=str(sum_md.parent),
                            summary_path=str(sum_md),
                            provider="codex-cli",
                            started_at=finished_at,
                            finished_at=finished_at,
                        )
                    )
                    records: list[DailySummaryRecord] = []
                    if include_important_record:
                        records.append(
                            DailySummaryRecord(
                                summary_id=f"{sum_id}--important-daily",
                                run_id=sum_id,
                                record_type="important_daily",
                                package_run_id=pkg_id,
                                date=pkg_date,
                                timezone="UTC",
                                important=True,
                                content_md=imp_body,
                                summary_path=str(sum_md),
                                created_at=finished_at,
                                updated_at=finished_at,
                            )
                        )
                    if include_point_record:
                        records.append(
                            DailySummaryRecord(
                                summary_id=f"{sum_id}--point-daily",
                                run_id=sum_id,
                                record_type="point_daily",
                                package_run_id=pkg_id,
                                date=pkg_date,
                                timezone="UTC",
                                important=False,
                                content_md=pt_body,
                                summary_path=str(sum_md),
                                created_at=finished_at,
                                updated_at=finished_at,
                            )
                        )
                    for rec in records:
                        store.upsert_daily_summary_record(rec)
                    store.persist_daily_message_points(
                        sum_id,
                        [
                            DailyMessagePointRecord(
                                point_id=f"pt_{sum_id}",
                                run_id=sum_id,
                                package_run_id=pkg_id,
                                date=pkg_date,
                                timezone="UTC",
                                source=SOURCE_TELEGRAM,
                                account_id="main",
                                origin_id=-1001,
                                occurred_at=finished_at,
                                content="Extracted structured point",
                                created_at=finished_at,
                                updated_at=finished_at,
                            )
                        ],
                    )
                    if active_job:
                        store.insert_daily_summary_job(
                            DailySummaryJobRecord(
                                job_id=f"job_{pkg_id}",
                                status="running",
                                date=pkg_date,
                                timezone="UTC",
                                package_run_id=pkg_id,
                                started_at=finished_at,
                                updated_at=finished_at,
                            )
                        )
                    if active_outbox:
                        store._conn.execute(
                            """
                            INSERT INTO delivery_outbox(
                              outbox_id, summary_run_id, account_id, origin_id, topic_id,
                              chunk_index, chunk_count, content, status, attempts, created_at, updated_at
                            )
                            VALUES (?, ?, 'main', -1001, 0, 1, 1, 'hello', 'retry', 1, ?, ?)
                            """,
                            (f"out_{sum_id}", sum_id, finished_at, finished_at),
                        )
                        store._conn.commit()
                    return pkg_base

                p_clean_imp = _seed_pkg(
                    "pkg_old_imp",
                    "sum_old_imp",
                    pkg_date="2026-11-15",
                    finished_at="2026-11-15T08:00:00+00:00",
                    attempt_subdir=True,
                    important_count=1,
                    include_important_record=True,
                    include_point_record=True,
                )
                expected_md_imp = (p_clean_imp / "attempt-2" / "summaries" / "sum_old_imp" / "summary.md").read_text(
                    encoding="utf-8"
                )

                # Simulate concurrent quarantine rename BEFORE DB summary_path is cleared -> read_run_content catches FileNotFoundError!
                (p_clean_imp / "attempt-2" / "summaries" / "sum_old_imp" / "summary.md").unlink()
                mid_race_md, _ = read_run_content(store, "summary", "sum_old_imp", "md")
                self.assertEqual(mid_race_md, expected_md_imp)

                p_clean_pt = _seed_pkg(
                    "pkg_old_pt",
                    "sum_old_pt",
                    pkg_date="2026-11-16",
                    finished_at="2026-11-16T08:00:00+00:00",
                    important_count=0,
                    include_important_record=False,
                    include_point_record=True,
                )
                expected_md_pt = (p_clean_pt / "summaries" / "sum_old_pt" / "summary.md").read_text(encoding="utf-8")

                # Verify atomic TOCTOU check inside insert_daily_summary_job(..., require_completed_package_files=True):
                # if package.json is removed between pre-check and BEGIN IMMEDIATE, job insertion is rejected!
                (p_clean_pt / "package.json").unlink()
                with self.assertRaisesRegex(ValueError, "Daily package intermediate files have expired"):
                    store.insert_daily_summary_job(
                        DailySummaryJobRecord(
                            job_id="job_toctou_race",
                            status="queued",
                            date="2026-11-16",
                            timezone="UTC",
                            package_run_id="pkg_old_pt",
                            started_at="2026-12-18T00:00:00+00:00",
                            updated_at="2026-12-18T00:00:00+00:00",
                        ),
                        require_completed_package_files=True,
                    )
                (p_clean_pt / "package.json").write_text('{"run_id":"pkg_old_pt"}', encoding="utf-8")

                p_recent_backfill = _seed_pkg(
                    "pkg_backrun_today",
                    "sum_backrun_today",
                    pkg_date="2026-01-10",
                    finished_at="2026-12-18T10:00:00+00:00",
                )
                p_active_job = _seed_pkg(
                    "pkg_active_job",
                    "sum_active_job",
                    pkg_date="2026-11-10",
                    finished_at="2026-11-10T08:00:00+00:00",
                    active_job=True,
                )
                p_active_outbox = _seed_pkg(
                    "pkg_active_outbox",
                    "sum_active_outbox",
                    pkg_date="2026-11-11",
                    finished_at="2026-11-11T08:00:00+00:00",
                    active_outbox=True,
                )
                p_unrec = _seed_pkg(
                    "pkg_unrecoverable",
                    "sum_unrecoverable",
                    pkg_date="2026-11-12",
                    finished_at="2026-11-12T08:00:00+00:00",
                    important_count=1,
                    include_important_record=False,
                    include_point_record=True,
                )

                res = cleanup_daily_packages(
                    store,
                    config,
                    retention_days=14,
                    cutoff_finished_at="2026-12-04T00:00:00+00:00",
                    dry_run=False,
                )
                self.assertEqual(res["cleaned_runs"], 2)
                self.assertEqual(res["skipped_recent_runs"], 1)
                self.assertEqual(res["skipped_active_runs"], 2)
                self.assertEqual(res["skipped_unrecoverable_runs"], 1)

                self.assertFalse(p_clean_imp.exists())
                self.assertFalse(p_clean_pt.exists())
                self.assertTrue(p_recent_backfill.exists())
                self.assertTrue(p_active_job.exists())
                self.assertTrue(p_active_outbox.exists())
                self.assertTrue(p_unrec.exists())

                cleaned_pkg = store.get_daily_package_run("pkg_old_imp")
                assert cleaned_pkg is not None
                self.assertIsNone(cleaned_pkg["package_json_path"])
                self.assertIsNone(cleaned_pkg["output_dir"])
                cleaned_sum = store.get_daily_summary_run("sum_old_imp")
                assert cleaned_sum is not None
                self.assertIsNone(cleaned_sum["summary_path"])
                rec_paths = store._conn.execute(
                    "SELECT summary_path FROM daily_summary_records WHERE run_id = 'sum_old_imp'"
                ).fetchall()
                self.assertTrue(all(r[0] is None for r in rec_paths))

                self.assertEqual(len(store.list_daily_message_points(run_id="sum_old_imp")), 1)
                reconstructed_imp, mime = read_run_content(store, "summary", "sum_old_imp", "md")
                self.assertIn("text/markdown", mime)
                self.assertEqual(reconstructed_imp, expected_md_imp)

                reconstructed_pt, _ = read_run_content(store, "summary", "sum_old_pt", "md")
                self.assertEqual(reconstructed_pt, expected_md_pt)

                with self.assertRaisesRegex(ValueError, "Daily package intermediate files have expired"):
                    read_run_content(store, "package", "pkg_old_imp", "json")
                with self.assertRaisesRegex(ValueError, "Daily package intermediate files have expired"):
                    enqueue_daily_summary_job(store, config, package_run_id="pkg_old_imp", force=True)
            finally:
                store.close()

    def test_cleanup_media_files_protection_corrupt_package_refusal_and_hardlink_dedup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg_path = self._write_config(root)
            config = load_config(cfg_path)
            store = ArchiveStore(config.storage.database)
            store.initialize()
            try:
                media_dir = root / "media" / "main" / "-1001"
                media_dir.mkdir(parents=True, exist_ok=True)

                f_dup1 = media_dir / "forward_a.mp4"
                f_dup2 = media_dir / "forward_b.mp4"
                payload = b"identical-video-payload-" * 256
                f_dup1.write_bytes(payload)
                f_dup2.write_bytes(payload)
                self.assertNotEqual(f_dup1.stat().st_ino, f_dup2.stat().st_ino)

                for mid, fpath in ((1, f_dup1), (2, f_dup2)):
                    store.upsert_message(
                        MessageRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="main",
                            chat_id=-1001,
                            message_id=mid,
                            sent_at="2026-12-18T00:00:00+00:00",
                            ingested_at="2026-12-18T00:00:00+00:00",
                            has_media=True,
                        ),
                        event_type="new",
                    )
                    store.upsert_media_file(
                        MediaFileRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="main",
                            chat_id=-1001,
                            message_id=mid,
                            file_path=str(fpath),
                            file_size=len(payload),
                        )
                    )

                f_pending = media_dir / "inflight_publish.jpg"
                f_pending.write_bytes(b"pending-bytes")
                store.upsert_message(
                    MessageRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="main",
                        chat_id=-1001,
                        message_id=3,
                        sent_at="2026-12-18T00:00:00+00:00",
                        ingested_at="2026-12-18T00:00:00+00:00",
                        has_media=True,
                    ),
                    event_type="new",
                )
                j3 = store.enqueue_media_download_job(account_id="main", chat_id=-1001, message_id=3)
                assert j3 is not None
                c3 = store.claim_media_download_job("main")
                assert c3 is not None
                store.record_media_download_pending_path(
                    str(c3["job_id"]),
                    expected_claim_token=int(c3["claim_token"]),
                    pending_file_path=str(f_pending),
                )

                # Stale canceled job whose pending_file_path IS referenced by a retained package.json:
                # ref-first ordering in cleanup_media_files MUST protect it during pending-path cleanup!
                f_pkg_ref = media_dir / "retained_pkg_img.png"
                f_pkg_ref.write_bytes(b"pkg-referenced-image")
                store._conn.execute(
                    """
                    INSERT INTO media_download_jobs(
                      job_id, source, account_id, chat_id, message_id, topic_id,
                      pending_file_path, status, attempts, max_attempts, claim_token,
                      created_at, updated_at, completed_at
                    )
                    VALUES (
                      'mdj_canceled_pkg_ref', 'telegram', 'main', -1001, 999, 0,
                      ?, 'canceled', 0, 8, 0,
                      '2026-12-01T00:00:00+00:00', '2026-12-01T00:00:00+00:00', '2026-12-01T00:00:00+00:00'
                    )
                    """,
                    (str(f_pkg_ref),),
                )
                store._conn.commit()

                pkg_dir = root / "daily-packages" / "2026-12-17" / "pkg_keep"
                pkg_dir.mkdir(parents=True, exist_ok=True)
                (pkg_dir / "package.json").write_text(
                    json.dumps(
                        {
                            "important_origins": [
                                {"messages": [{"media_files": [{"file_path": str(f_pkg_ref)}]}]}
                            ]
                        }
                    ),
                    encoding="utf-8",
                )

                active_part_file = media_dir / f".part-{c3['job_id']}-t{c3['claim_token']}" / "partial.bin"
                active_part_file.parent.mkdir(parents=True, exist_ok=True)
                active_part_file.write_bytes(b"partial")

                dead_part_dir = media_dir / ".part-mdj_nonexistent-t1"
                dead_part_dir.mkdir(parents=True, exist_ok=True)
                (dead_part_dir / "dead.bin").write_bytes(b"dead")

                f_orphan = media_dir / "unreferenced_orphan.bin"
                f_orphan.write_bytes(b"orphan-bytes-to-clean")

                # 0) Corrupt package.json MUST refuse destructive quarantine/delete and leave f_orphan & f_pkg_ref intact!
                corrupt_dir = root / "daily-packages" / "2026-12-18" / "pkg_corrupt"
                corrupt_dir.mkdir(parents=True, exist_ok=True)
                corrupt_json = corrupt_dir / "package.json"
                corrupt_json.write_text("{corrupt-json", encoding="utf-8")
                with self.assertRaisesRegex(RuntimeError, "Refusing destructive media cleanup"):
                    cleanup_media_files(
                        store,
                        config,
                        unreferenced_action="quarantine",
                        dedup_hardlinks=False,
                        dry_run=False,
                    )
                self.assertTrue(f_orphan.is_file())
                self.assertTrue(f_pkg_ref.is_file())
                corrupt_json.unlink()
                corrupt_dir.rmdir()

                # 1) Dry-run audit + dedup report
                dry = cleanup_media_files(
                    store,
                    config,
                    unreferenced_action="quarantine",
                    dedup_hardlinks=True,
                    dry_run=True,
                )
                self.assertEqual(dry["unreferenced"]["count"], 1)
                self.assertEqual(dry["unreferenced"]["acted_count"], 0)
                self.assertEqual(dry["dedup"]["duplicate_files"], 1)
                self.assertEqual(dry["dedup"]["relinked_files"], 0)
                self.assertTrue(f_orphan.exists())
                self.assertTrue(dead_part_dir.exists())
                self.assertNotEqual(f_dup1.stat().st_ino, f_dup2.stat().st_ino)

                # 2) Apply quarantine + hardlink dedup
                applied = cleanup_media_files(
                    store,
                    config,
                    unreferenced_action="quarantine",
                    dedup_hardlinks=True,
                    dry_run=False,
                )
                self.assertEqual(applied["unreferenced"]["acted_count"], 1)
                self.assertEqual(applied["dedup"]["relinked_files"], 1)
                self.assertFalse(f_orphan.exists())
                self.assertFalse(dead_part_dir.exists())
                quarantined = root / "media" / ".quarantine-unreferenced" / "main" / "-1001" / "unreferenced_orphan.bin"
                self.assertTrue(quarantined.is_file())

                self.assertTrue(f_pending.is_file())
                self.assertTrue(f_pkg_ref.is_file())
                self.assertTrue(active_part_file.is_file())

                self.assertTrue(f_dup1.is_file() and f_dup2.is_file())
                self.assertEqual(f_dup1.stat().st_ino, f_dup2.stat().st_ino)
                self.assertEqual(f_dup1.stat().st_nlink, 2)
                self.assertEqual(f_dup2.read_bytes(), payload)
            finally:
                store.close()



class TestSchemaV23Round2Regressions(unittest.TestCase):
    def test_r2_p0_replace_database_holds_exclusive_lock_through_os_replace(self) -> None:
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

    def test_r2_p1_cleanup_media_atomic_begin_immediate_protects_concurrently_published_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "archive.db"
            store = ArchiveStore(db_path)
            store.initialize()
            store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="acc",
                    chat_id=77,
                    message_id=1,
                    sent_at="2026-12-18T00:00:00+00:00",
                    text="with media",
                    has_media=True,
                    media_kind="photo",
                ),
                event_type="new",
            )
            media_dir = root / "media" / "acc" / "77"
            media_dir.mkdir(parents=True, exist_ok=True)
            late_pub = media_dir / "1_0.jpg"
            late_pub.write_bytes(b"freshly-published-photo")

            orig_act = store.act_on_unreferenced_media_candidate

            def race_publish_before_act(file_path: str, **kwargs: object) -> bool:
                if Path(file_path).resolve() == late_pub.resolve():
                    store.upsert_media_file(
                        MediaFileRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="acc",
                            chat_id=77,
                            message_id=1,
                            file_index=0,
                            file_path=str(late_pub),
                            media_kind="photo",
                            mime_type="image/jpeg",
                            file_size=late_pub.stat().st_size,
                        )
                    )
                return orig_act(file_path, **kwargs)  # type: ignore[arg-type]

            with mock.patch.object(store, "act_on_unreferenced_media_candidate", side_effect=race_publish_before_act):
                res = cleanup_media_files(
                    store,
                    unreferenced_action="delete",
                    dry_run=False,
                )
            self.assertEqual(res["unreferenced"]["acted_count"], 0)
            self.assertTrue(late_pub.is_file(), "Newly published media_files attachment must not be deleted")
            store.close()

    def test_r2_p1_missing_or_empty_database_rejected_by_cli_and_cleanup_media(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            missing_db = root / "missing" / "archive.db"
            media_file = root / "missing" / "media" / "acc" / "1" / "keep.jpg"
            media_file.parent.mkdir(parents=True, exist_ok=True)
            media_file.write_bytes(b"precious-existing-media")
            cfg_path = root / "config.yml"
            cfg_path.write_text(
                f"storage:\n  data_dir: {root / 'missing'}\n  database: {missing_db}\ntelegram:\n  api_id: 1\n  api_hash: h\n  accounts: []\nlogging:\n  level: WARNING\n  file: null\n",
                encoding="utf-8",
            )

            for argv in (
                ["--config", str(cfg_path), "cleanup-raw-json", "--dry-run"],
                ["--config", str(cfg_path), "cleanup-daily-packages", "--dry-run"],
                ["--config", str(cfg_path), "cleanup-media"],
                ["--config", str(cfg_path), "cleanup-media", "--apply", "--unreferenced", "delete"],
                ["--config", str(cfg_path), "upgrade-db"],
            ):
                rc = cli_main(argv)
                self.assertEqual(rc, 2)
                self.assertFalse(missing_db.exists(), f"Must not create missing DB for {argv}")
                self.assertTrue(media_file.is_file(), f"Must not touch media/ when DB is missing for {argv}")

            empty_store = ArchiveStore(missing_db)
            empty_store.initialize()
            with self.assertRaises(RuntimeError):
                cleanup_media_files(empty_store, unreferenced_action="delete", dry_run=False)
            self.assertTrue(media_file.is_file())
            allowed = cleanup_media_files(
                empty_store,
                unreferenced_action="delete",
                dry_run=False,
                allow_empty_archive=True,
            )
            self.assertEqual(allowed["unreferenced"]["acted_count"], 1)
            self.assertFalse(media_file.exists())
            empty_store.close()

    def test_r2_p1_backfill_newer_edit_policy_disabled_and_oversized_media(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = ArchiveStore(root / "archive.db")
            store.initialize()
            store.upsert_account(AccountRecord(source=SOURCE_TELEGRAM, account_id="acc", display_name="Acc"))
            store.set_backup_policy(
                BackupPolicyRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="acc",
                    origin_id=-100555,
                    topic_id=0,
                    enabled=True,
                    capture_text=True,
                    capture_media_metadata=True,
                    download_media=True,
                    download_stickers=False,
                )
            )
            service = TelegramArchiveService(
                TelegramAccountConfig(account_id="acc", api_id=1, api_hash="h", session_name="s"),
                store,
                backfill=BackfillConfig(enabled=False),
                media_download=MediaDownloadConfig(max_file_size_mb=10),
            )
            service.client = _FakeMediaClient({})

            media_dir = root / "media" / "acc" / "-100555"
            media_dir.mkdir(parents=True, exist_ok=True)
            f1 = media_dir / "10_0.mp4"
            f2 = media_dir / "20_0.mp4"
            f1.write_bytes(b"old-10")
            f2.write_bytes(b"old-20")

            async def _exercise() -> None:
                for mid, fp in ((10, f1), (20, f2)):
                    await service._store_message(
                        _FakeTelegramMessage(mid, -100555, text=f"c-{mid}", media=MessageMediaDocument(size=1024)),
                        "new",
                    )
                    store.upsert_media_file(
                        MediaFileRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="acc",
                            chat_id=-100555,
                            message_id=mid,
                            file_index=0,
                            file_path=str(fp),
                            media_kind="video",
                            mime_type="video/mp4",
                            file_size=6,
                        )
                    )

                # 1) Backfill discovers a newer edit on msg 20 with oversized replacement media -> supersedes stale f2
                await service._store_message(
                    _FakeTelegramMessage(
                        20,
                        -100555,
                        text="c-20-oversized",
                        media=MessageMediaDocument(size=25 * 1024 * 1024),
                        edit_date=datetime(2026, 12, 18, 2, 0, tzinfo=timezone.utc),
                    ),
                    "backfill",
                )
                self.assertEqual(store.list_media_files(account_id="acc", chat_id=-100555, message_id=20), [])
                self.assertFalse(f2.exists())

                # 2) Disable download_media & capture_media_metadata; backfill newer edit on msg 10 -> preserves f1
                store.set_backup_policy(
                    BackupPolicyRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="acc",
                        origin_id=-100555,
                        topic_id=0,
                        enabled=True,
                        capture_text=True,
                        capture_media_metadata=False,
                        download_media=False,
                        download_stickers=False,
                    )
                )
                await service._store_message(
                    _FakeTelegramMessage(
                        10,
                        -100555,
                        text="c-10-policy-off",
                        media=MessageMediaDocument(size=2048),
                        edit_date=datetime(2026, 12, 18, 3, 0, tzinfo=timezone.utc),
                    ),
                    "backfill",
                )
                self.assertEqual(len(store.list_media_files(account_id="acc", chat_id=-100555, message_id=10)), 1)
                self.assertTrue(f1.is_file())

            asyncio.run(_exercise())
            store.close()

    def test_r2_p1_message_deleted_during_worker_get_messages_preserves_media_and_delete_event(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = ArchiveStore(root / "archive.db")
            store.initialize()
            store.upsert_account(AccountRecord(source=SOURCE_TELEGRAM, account_id="acc", display_name="Acc"))
            store.set_backup_policy(
                BackupPolicyRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="acc",
                    origin_id=-100777,
                    topic_id=0,
                    enabled=True,
                    capture_text=True,
                    capture_media_metadata=True,
                    download_media=True,
                    download_stickers=False,
                )
            )
            media_dir = root / "media" / "acc" / "-100777"
            media_dir.mkdir(parents=True, exist_ok=True)
            archived_file = media_dir / "88_0.jpg"
            archived_file.write_bytes(b"original-archived-image")

            store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="acc",
                    chat_id=-100777,
                    message_id=88,
                    sent_at="2026-12-18T01:00:00+00:00",
                    edited_at="2026-12-18T02:00:00+00:00",
                    text="edited before delete",
                    has_media=True,
                    media_kind="photo",
                ),
                event_type="edit",
            )
            store.upsert_media_file(
                MediaFileRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="acc",
                    chat_id=-100777,
                    message_id=88,
                    file_index=0,
                    file_path=str(archived_file),
                    media_kind="photo",
                    mime_type="image/jpeg",
                    file_size=archived_file.stat().st_size,
                )
            )
            store._conn.execute(
                """
                INSERT INTO media_download_jobs(
                  job_id, source, account_id, chat_id, message_id, topic_id, media_kind,
                  is_sticker_like, replace_existing, target_edited_at, pending_file_path,
                  status, attempts, max_attempts, claim_token, created_at, updated_at
                )
                VALUES ('mdj_del_race', 'telegram', 'acc', -100777, 88, 0, 'photo', 0, 1,
                        '2026-12-18T02:00:00+00:00', NULL, 'pending', 0, 5, 0,
                        '2026-12-18T02:00:00+00:00', '2026-12-18T02:00:00+00:00')
                """
            )
            store._conn.commit()
            service = TelegramArchiveService(
                TelegramAccountConfig(account_id="acc", api_id=1, api_hash="h", session_name="s"),
                store,
                backfill=BackfillConfig(enabled=False),
                media_download=MediaDownloadConfig(max_file_size_mb=100),
            )

            class _DeleteDuringFetchClient:
                def is_connected(self) -> bool:
                    return True

                async def get_messages(self, chat_id: int, ids: int | None = None, **kwargs: object) -> object:
                    # Job is already claimed ('downloading') when worker awaits get_messages()!
                    job_now = store.get_media_download_job("mdj_del_race")
                    assert job_now is not None and job_now["status"] == "downloading"
                    store.mark_deleted(SOURCE_TELEGRAM, -100777, [88], account_id="acc")
                    return None

            service.client = _DeleteDuringFetchClient()
            asyncio.run(service.process_pending_media_downloads())

            self.assertTrue(archived_file.is_file(), "Deleted message's archived attachment must be preserved")
            self.assertEqual(len(store.list_media_files(account_id="acc", chat_id=-100777, message_id=88)), 1)
            evts = store.list_events(after=0, limit=10)["items"]
            self.assertEqual(len(evts), 1)
            self.assertEqual(evts[0]["event_type"], "delete")
            store.close()

    def test_r2_p1_active_daily_package_build_defers_superseded_media_unlink_until_package_json_written(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = ArchiveStore(root / "archive.db")
            store.initialize()
            media_dir = root / "media" / "acc" / "10"
            media_dir.mkdir(parents=True, exist_ok=True)
            old_media = media_dir / "5_0.jpg"
            old_media.write_bytes(b"needed-by-in-flight-daily-package")

            pkg_dir = root / "daily-packages" / "2026-12-18" / "pkg_inflight"
            pkg_json = pkg_dir / "package.json"
            now_iso = datetime.now(timezone.utc).isoformat()
            store.upsert_daily_package_run(
                DailyPackageRunRecord(
                    run_id="pkg_inflight",
                    status="running",
                    date="2026-12-18",
                    timezone="UTC",
                    output_dir=str(pkg_dir),
                    package_json_path=str(pkg_json),
                    package_md_path=str(pkg_dir / "package.md"),
                    started_at=now_iso,
                    finished_at=None,
                )
            )
            store._conn.execute(
                """
                INSERT INTO media_download_jobs(
                  job_id, source, account_id, chat_id, message_id, topic_id, media_kind,
                  is_sticker_like, replace_existing, target_edited_at, pending_file_path,
                  status, attempts, max_attempts, claim_token, created_at, updated_at, completed_at
                )
                VALUES ('mdj_pkg_race', 'telegram', 'acc', 10, 5, 0, 'photo', 0, 0, NULL, ?,
                        'canceled', 0, 1, 1, ?, ?, ?)
                """,
                (str(old_media), now_iso, now_iso, now_iso),
            )
            store._conn.commit()

            cleared, unlinked = store.cleanup_media_download_pending_path(
                "mdj_pkg_race",
                expected_claim_token=1,
                require_downloading=False,
            )
            self.assertFalse(cleared)
            self.assertIsNone(unlinked)
            self.assertTrue(old_media.is_file())

            pkg_dir.mkdir(parents=True, exist_ok=True)
            pkg_json.write_text(
                json.dumps(
                    {
                        "important_origins": [
                            {"messages": [{"message_id": 5, "media_files": [{"file_path": str(old_media)}]}]}
                        ]
                    }
                ),
                encoding="utf-8",
            )
            store.upsert_daily_package_run(
                DailyPackageRunRecord(
                    run_id="pkg_inflight",
                    status="completed",
                    date="2026-12-18",
                    timezone="UTC",
                    output_dir=str(pkg_dir),
                    package_json_path=str(pkg_json),
                    package_md_path=str(pkg_dir / "package.md"),
                    started_at=now_iso,
                    finished_at=datetime.now(timezone.utc).isoformat(),
                )
            )

            cleared2, unlinked2 = store.cleanup_media_download_pending_path(
                "mdj_pkg_race",
                expected_claim_token=1,
                require_downloading=False,
            )
            self.assertTrue(cleared2)
            self.assertIsNone(unlinked2)
            self.assertTrue(old_media.is_file())
            store.close()

    def test_r2_p1_imported_message_preserves_raw_json_on_plain_text_backfill(self) -> None:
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

    def test_r2_p2_v22_no_upgrade_vacuum_into_and_batched_prune_and_memory_secure_delete(self) -> None:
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


class TestSchemaV23Round3Regressions(unittest.TestCase):
    def test_r3_p1_interrupted_v23_migration_fences_v22_and_reconciles_newer_events(self) -> None:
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

    def test_r3_p1_replacement_worker_missing_message_before_delete_event_preserves_archived_media(self) -> None:
        from telethon.tl.patched import MessageService

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = ArchiveStore(root / "archive.db")
            store.initialize()
            try:
                store.upsert_account(AccountRecord(source=SOURCE_TELEGRAM, account_id="acc", display_name="Acc"))
                store.set_backup_policy(
                    BackupPolicyRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="acc",
                        origin_id=-100888,
                        topic_id=0,
                        enabled=True,
                        capture_text=True,
                        capture_media_metadata=True,
                        download_media=True,
                    )
                )
                media_dir = root / "media" / "acc" / "-100888"
                media_dir.mkdir(parents=True, exist_ok=True)
                f_deleted = media_dir / "89_0.jpg"
                f_service = media_dir / "90_0.jpg"
                f_deleted.write_bytes(b"pre-delete-attachment")
                f_service.write_bytes(b"service-attachment")

                for mid, fp in ((89, f_deleted), (90, f_service)):
                    store.upsert_message(
                        MessageRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="acc",
                            chat_id=-100888,
                            message_id=mid,
                            sent_at="2026-12-18T01:00:00+00:00",
                            edited_at="2026-12-18T02:00:00+00:00",
                            text=f"msg-{mid}",
                            has_media=True,
                            media_kind="photo",
                        ),
                        event_type="edit",
                    )
                    store.upsert_media_file(
                        MediaFileRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="acc",
                            chat_id=-100888,
                            message_id=mid,
                            file_index=0,
                            file_path=str(fp),
                            media_kind="photo",
                            mime_type="image/jpeg",
                            file_size=fp.stat().st_size,
                        )
                    )
                    store._conn.execute(
                        """
                        INSERT INTO media_download_jobs(
                          job_id, source, account_id, chat_id, message_id, topic_id, media_kind,
                          is_sticker_like, replace_existing, target_edited_at, pending_file_path,
                          status, attempts, max_attempts, claim_token, created_at, updated_at
                        )
                        VALUES (?, 'telegram', 'acc', -100888, ?, 0, 'photo', 0, 1,
                                '2026-12-18T02:00:00+00:00', NULL, 'pending', 0, 5, 0,
                                '2026-12-18T02:00:00+00:00', '2026-12-18T02:00:00+00:00')
                        """,
                        (f"mdj_r3_{mid}", mid),
                    )
                    store._conn.commit()

                class _FakeServiceMessage(MessageService):
                    def __init__(self, mid: int, cid: int) -> None:
                        self.id = mid
                        self._fake_chat_id = cid

                    @property
                    def chat_id(self) -> int:
                        return self._fake_chat_id

                svc_msg = _FakeServiceMessage(90, -100888)

                service = TelegramArchiveService(
                    TelegramAccountConfig(account_id="acc", api_id=1, api_hash="h", session_name="s"),
                    store,
                    backfill=BackfillConfig(enabled=False),
                    media_download=MediaDownloadConfig(max_file_size_mb=100),
                )
                # Message 89 returns None (deleted on Telegram before MessageDeleted notification arrives);
                # Message 90 returns a MessageService instance.
                service.client = _FakeMediaClient({(-100888, 90): svc_msg})
                asyncio.run(service.process_pending_media_downloads())

                # Message 89's archived media MUST survive so the subsequent delete event still has its attachment!
                self.assertTrue(f_deleted.is_file())
                self.assertEqual(len(store.list_media_files(account_id="acc", chat_id=-100888, message_id=89)), 1)
                j89 = store.get_media_download_job("mdj_r3_89")
                assert j89 is not None
                self.assertEqual((j89["status"], j89["error_code"]), ("canceled", "message_not_found"))

                # Subsequent MessageDeleted arrives cleanly with archived attachment intact.
                store.mark_deleted(SOURCE_TELEGRAM, -100888, [89], account_id="acc")
                self.assertTrue(f_deleted.is_file())
                self.assertEqual(len(store.list_media_files(account_id="acc", chat_id=-100888, message_id=89)), 1)

                # Message 90 (existing MessageService without downloadable media) supersedes old media as expected.
                self.assertEqual(store.list_media_files(account_id="acc", chat_id=-100888, message_id=90), [])
                self.assertFalse(f_service.exists())
            finally:
                store.close()

    def test_r3_p1_resumed_daily_summary_job_over_6h_old_protects_pending_media(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = ArchiveStore(root / "archive.db")
            store.initialize()
            try:
                media_dir = root / "media" / "acc" / "10"
                media_dir.mkdir(parents=True, exist_ok=True)
                pending_file = media_dir / "resumed_pkg.jpg"
                pending_file.write_bytes(b"needed-by-reclaimed-worker")

                now_dt = datetime.now(timezone.utc)
                eight_hours_ago = (now_dt - timedelta(hours=8)).isoformat()
                now_iso = now_dt.isoformat()
                lease_future = (now_dt + timedelta(minutes=10)).isoformat()
                pkg_dir = root / "daily-packages" / "2026-12-18" / "pkg_resume"

                store.upsert_daily_package_run(
                    DailyPackageRunRecord(
                        run_id="pkg_resume",
                        status="running",
                        date="2026-12-18",
                        timezone="UTC",
                        output_dir=str(pkg_dir),
                        package_json_path=str(pkg_dir / "package.json"),
                        package_md_path=str(pkg_dir / "package.md"),
                        started_at=eight_hours_ago,
                        finished_at=None,
                    )
                )
                store.insert_daily_summary_job(
                    DailySummaryJobRecord(
                        job_id="job_reclaimed_after_8h",
                        status="running",
                        date="2026-12-18",
                        timezone="UTC",
                        package_run_id="pkg_resume",
                        worker_id="worker-2",
                        attempt=2,
                        lease_until=lease_future,
                        heartbeat_at=now_iso,
                        started_at=eight_hours_ago,
                        updated_at=now_iso,
                    )
                )
                store._conn.execute(
                    """
                    INSERT INTO media_download_jobs(
                      job_id, source, account_id, chat_id, message_id, topic_id, media_kind,
                      is_sticker_like, replace_existing, target_edited_at, pending_file_path,
                      status, attempts, max_attempts, claim_token, created_at, updated_at, completed_at
                    )
                    VALUES ('mdj_reclaimed_pkg', 'telegram', 'acc', 10, 5, 0, 'photo', 0, 0, NULL, ?,
                            'canceled', 0, 1, 1, ?, ?, ?)
                    """,
                    (str(pending_file), now_iso, now_iso, now_iso),
                )
                store._conn.commit()

                # Even BEFORE worker-2 re-upserts daily_package_runs, the live reclaimed job lease protects pending_file!
                self.assertTrue(store.has_active_daily_package_run())
                cleared, unlinked = store.cleanup_media_download_pending_path(
                    "mdj_reclaimed_pkg",
                    expected_claim_token=1,
                    require_downloading=False,
                )
                self.assertFalse(cleared)
                self.assertIsNone(unlinked)
                self.assertTrue(pending_file.is_file())

                # And when worker-2 upserts the resumed running package run, started_at refreshes to now_iso!
                updated_pkg = store.upsert_daily_package_run_for_job(
                    DailyPackageRunRecord(
                        run_id="pkg_resume",
                        status="running",
                        date="2026-12-18",
                        timezone="UTC",
                        output_dir=str(pkg_dir / "attempt-2"),
                        package_json_path=str(pkg_dir / "attempt-2" / "package.json"),
                        package_md_path=str(pkg_dir / "attempt-2" / "package.md"),
                        started_at=now_iso,
                        finished_at=None,
                    ),
                    job_id="job_reclaimed_after_8h",
                    worker_id="worker-2",
                    attempt=2,
                    now=now_iso,
                )
                assert updated_pkg is not None
                self.assertEqual(updated_pkg["started_at"], now_iso)
            finally:
                store.close()

    def test_r3_p1_cleanup_media_caches_large_retained_packages_without_reparsing_under_write_lock(self) -> None:
        from tele_mess_core import maintenance as maint_mod
        from tele_mess_core.archive import store as store_mod

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "archive.db"
            store = ArchiveStore(db_path)
            store.initialize()
            try:
                store.upsert_message(
                    MessageRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="acc",
                        chat_id=-1001,
                        message_id=1,
                        sent_at="2026-12-18T00:00:00+00:00",
                        text="keep reaction responsive",
                    ),
                    event_type="new",
                )
                media_dir = root / "media" / "acc" / "-1001"
                media_dir.mkdir(parents=True, exist_ok=True)
                kept_by_pkg = media_dir / "kept_by_pkg.jpg"
                kept_by_pkg.write_bytes(b"pkg-ref")

                # Create 4 large retained package.json files (~1 MiB each) aged >1s so mtime is non-racy.
                old_epoch = time.time() - 10.0
                daily_root = root / "daily-packages"
                filler = "x" * 2048
                for idx in range(4):
                    pdir = daily_root / f"2026-12-1{idx}" / f"pkg_big_{idx}"
                    pdir.mkdir(parents=True, exist_ok=True)
                    pjson = pdir / "package.json"
                    payload = {
                        "run_id": f"pkg_big_{idx}",
                        "padding": [filler for _ in range(450)],
                        "important_origins": [
                            {
                                "messages": [
                                    {
                                        "message_id": 1,
                                        "media_files": [{"file_path": str(kept_by_pkg)}] if idx == 0 else [],
                                    }
                                ]
                            }
                        ],
                    }
                    pjson.write_text(json.dumps(payload), encoding="utf-8")
                    os.utime(pjson, (old_epoch, old_epoch))
                    os.utime(pdir, (old_epoch, old_epoch))
                    os.utime(pdir.parent, (old_epoch, old_epoch))
                os.utime(daily_root, (old_epoch, old_epoch))

                candidates: list[Path] = []
                for idx in range(40):
                    cand = media_dir / f"orphan_{idx:03d}.bin"
                    cand.write_bytes(b"orphan")
                    candidates.append(cand)
                late_pkg_target = candidates[-1]

                parse_calls = 0
                real_collect = store_mod.collect_package_json_media_refs

                def counted_collect(pkg_json: Path):
                    nonlocal parse_calls
                    parse_calls += 1
                    return real_collect(pkg_json)

                orig_act = store.act_on_unreferenced_media_candidate

                def inject_late_package_and_reaction(file_path: str, **kwargs: object) -> bool:
                    # Halfway through candidates, write a concurrent reaction on a separate ArchiveStore connection
                    # AND publish a brand-new completed package.json protecting late_pkg_target!
                    if Path(file_path).resolve() == late_pkg_target.resolve():
                        writer = ArchiveStore(db_path)
                        try:
                            writer.update_reactions(
                                SOURCE_TELEGRAM,
                                -1001,
                                1,
                                [{"emoticon": "👍", "count": 1}],
                                account_id="acc",
                            )
                            new_pdir = daily_root / "2026-12-18" / "pkg_late"
                            new_pdir.mkdir(parents=True, exist_ok=True)
                            new_pjson = new_pdir / "package.json"
                            new_pjson.write_text(
                                json.dumps(
                                    {
                                        "important_origins": [
                                            {"messages": [{"media_files": [{"file_path": str(late_pkg_target)}]}]}
                                        ]
                                    }
                                ),
                                encoding="utf-8",
                            )
                            writer.upsert_daily_package_run(
                                DailyPackageRunRecord(
                                    run_id="pkg_late",
                                    status="completed",
                                    date="2026-12-18",
                                    timezone="UTC",
                                    output_dir=str(new_pdir),
                                    package_json_path=str(new_pjson),
                                    package_md_path=str(new_pdir / "package.md"),
                                    started_at="2026-12-18T00:00:00+00:00",
                                    finished_at="2026-12-18T00:01:00+00:00",
                                )
                            )
                        finally:
                            writer.close()
                    return orig_act(file_path, **kwargs)  # type: ignore[arg-type]

                with (
                    mock.patch.object(store_mod, "collect_package_json_media_refs", side_effect=counted_collect),
                    mock.patch.object(maint_mod, "collect_package_json_media_refs", side_effect=counted_collect),
                    mock.patch.object(store, "act_on_unreferenced_media_candidate", side_effect=inject_late_package_and_reaction),
                ):
                    res = cleanup_media_files(store, unreferenced_action="delete", dry_run=False)

                # 4 initial package.json files parsed ONCE outside BEGIN IMMEDIATE + 1 newly created pkg_late parsed ONCE!
                self.assertLessEqual(parse_calls, 6)
                self.assertEqual(res["unreferenced"]["acted_count"], 39)
                self.assertTrue(kept_by_pkg.is_file())
                self.assertTrue(late_pkg_target.is_file(), "Concurrently completed package.json reference must survive")
            finally:
                store.close()

    def test_r3_p2_concurrent_vacuum_into_same_target_preserves_winner_backup(self) -> None:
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

    def test_r3_p2_empty_archive_refusal_runs_before_orphan_staging_mutation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            empty_store = ArchiveStore(root / "archive.db")
            empty_store.initialize()
            try:
                staging_file = root / "media" / "acc" / "1" / ".part-mdj_dead-t1" / "partial.bin"
                staging_file.parent.mkdir(parents=True, exist_ok=True)
                staging_file.write_bytes(b"staging-bytes")
                orphan_media = root / "media" / "acc" / "1" / "keep.jpg"
                orphan_media.write_bytes(b"keep-bytes")

                with self.assertRaisesRegex(RuntimeError, "Refusing destructive media cleanup against an empty archive"):
                    cleanup_media_files(empty_store, unreferenced_action="delete", dry_run=False)

                self.assertTrue(staging_file.is_file(), "Orphan staging dir must not be deleted before empty-archive refusal")
                self.assertTrue(orphan_media.is_file())
            finally:
                empty_store.close()

    def test_r3_p2_missing_db_maintenance_cli_does_not_create_log_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            missing_db = root / "data" / "archive.db"
            log_file = root / "logs" / "tele-mess-core.log"
            cfg_path = root / "config.yml"
            cfg_path.write_text(
                f"storage:\n  data_dir: {root / 'data'}\n  database: {missing_db}\n"
                f"telegram:\n  api_id: 1\n  api_hash: h\n  accounts: []\n"
                f"logging:\n  level: INFO\n  file: {log_file}\n",
                encoding="utf-8",
            )
            rc = cli_main(["--config", str(cfg_path), "cleanup-media"])
            self.assertEqual(rc, 2)
            self.assertFalse(log_file.exists())
            self.assertFalse((root / "logs").exists())

    def test_r3_p2_cleanup_raw_json_dry_run_reports_all_category_eligibilities(self) -> None:
        from tele_mess_core.maintenance import cleanup_message_raw_json

        with tempfile.TemporaryDirectory() as tmp:
            store = ArchiveStore(Path(tmp) / "archive.db")
            store.initialize()
            try:
                now_iso = datetime.now(timezone.utc).isoformat()
                old_op_iso = (datetime.now(timezone.utc) - timedelta(days=45)).isoformat()
                store.upsert_message(
                    MessageRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="acc",
                        chat_id=1,
                        message_id=1,
                        sent_at=now_iso,
                        text="recent plain text",
                        has_media=False,
                        raw_json='{"recent_plain": 1}',
                    ),
                    event_type="new",
                )
                store._conn.execute(
                    """
                    INSERT INTO users(source, account_id, user_id, username, display_name, is_bot, updated_at, raw_json)
                    VALUES ('telegram', 'acc', 42, 'alice', 'Alice', 0, ?, '{"legacy_user": true}')
                    """,
                    (now_iso,),
                )
                store._conn.commit()
                store.add_operation_event(
                    OperationEventRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="acc",
                        operation="poll",
                        status="ok",
                        occurred_at=old_op_iso,
                    )
                )
                store.add_operation_event(
                    OperationEventRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="acc",
                        operation="poll",
                        status="failed",
                        message="keep failed",
                        occurred_at=old_op_iso,
                    )
                )

                dry = cleanup_message_raw_json(
                    store,
                    retention_days=7,
                    dry_run=True,
                    clear_plain_text=True,
                    clear_user_raw=True,
                    prune_ok_operations_days=30,
                )
                self.assertEqual(dry["cutoff_eligible"]["message_count"], 0)
                self.assertEqual(dry["plain_text_eligible"]["message_count"], 1)
                self.assertEqual(dry["eligible"]["message_count"], 1)
                self.assertGreater(dry["eligible"]["raw_json_bytes"], 0)
                self.assertEqual(dry["users_raw_json_eligible"], 1)
                self.assertEqual(dry["prune_ok_operation_events_eligible"], 1)
                self.assertEqual(dry["removed"]["message_count"], 0)
                self.assertEqual(dry["plain_text_removed"]["message_count"], 0)
                self.assertEqual(dry["users_raw_json_cleared"], 0)
                self.assertEqual(dry["pruned_ok_operation_events"], 0)

                applied = cleanup_message_raw_json(
                    store,
                    retention_days=7,
                    dry_run=False,
                    clear_plain_text=True,
                    clear_user_raw=True,
                    prune_ok_operations_days=30,
                )
                self.assertEqual(applied["plain_text_removed"], dry["plain_text_eligible"])
                self.assertEqual(applied["users_raw_json_cleared"], dry["users_raw_json_eligible"])
                self.assertEqual(applied["pruned_ok_operation_events"], dry["prune_ok_operation_events_eligible"])
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
