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


class MediaCapAndCleanupTest(StorageArchiveTestBase):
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

    def test_cleanup_media_atomic_begin_immediate_protects_concurrently_published_file(self) -> None:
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
            store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="acc",
                    chat_id=77,
                    message_id=2,
                    sent_at="2026-12-18T00:01:00+00:00",
                    text="with symlinked media",
                    has_media=True,
                    media_kind="photo",
                ),
                event_type="new",
            )
            media_dir = root / "media" / "acc" / "77"
            media_dir.mkdir(parents=True, exist_ok=True)
            late_pub = media_dir / "1_0.jpg"
            late_pub.write_bytes(b"freshly-published-photo")
            symlink_pub = media_dir / "2_%_0.jpg"
            symlink_pub.write_bytes(b"symlink-aliased-photo")
            alias_dir = root / "media-alias"
            os.symlink(media_dir, alias_dir)

            orig_act = store.act_on_unreferenced_media_candidate

            def race_publish_before_act(file_path: str, **kwargs: object) -> bool:
                resolved = Path(file_path).resolve()
                if resolved == late_pub.resolve():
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
                elif resolved == symlink_pub.resolve():
                    store.upsert_media_file(
                        MediaFileRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="acc",
                            chat_id=77,
                            message_id=2,
                            file_index=0,
                            file_path=str(alias_dir / symlink_pub.name),
                            media_kind="photo",
                            mime_type="image/jpeg",
                            file_size=symlink_pub.stat().st_size,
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
            self.assertEqual(len(store.list_media_files(account_id="acc")), 2)
            self.assertTrue(late_pub.is_file(), "Newly published media_files attachment must not be deleted")
            self.assertTrue(symlink_pub.is_file(), "Symlink-aliased media_files attachment must not be deleted")
            store.close()

    def test_backfill_newer_edit_policy_disabled_and_oversized_media(self) -> None:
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

    def test_message_deleted_during_worker_get_messages_preserves_media_and_delete_event(self) -> None:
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

    def test_active_daily_package_build_defers_superseded_media_unlink_until_package_json_written(self) -> None:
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

    def test_replacement_worker_missing_message_before_delete_event_preserves_archived_media(self) -> None:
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

    def test_cleanup_media_caches_large_retained_packages_without_reparsing_under_write_lock(self) -> None:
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

    def test_empty_archive_refusal_runs_before_orphan_staging_mutation(self) -> None:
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


    def test_empty_archive_with_stale_pending_or_missing_active_row_refuses_unreferenced_deletion(self) -> None:
        for case in ("stale_pending", "missing_active"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                empty_store = ArchiveStore(root / "archive.db")
                empty_store.initialize()
                try:
                    media_dir = root / "media" / "acc" / "1"
                    media_dir.mkdir(parents=True, exist_ok=True)
                    keep_file = media_dir / "keep.jpg"
                    keep_file.write_bytes(b"keep-bytes")
                    now_iso = "2026-12-18T00:00:00+00:00"
                    if case == "stale_pending":
                        empty_store._conn.execute(
                            """
                            INSERT INTO media_download_jobs(
                              job_id, source, account_id, chat_id, message_id, topic_id,
                              pending_file_path, status, attempts, max_attempts, claim_token,
                              created_at, updated_at, completed_at
                            )
                            VALUES ('mdj_gone', 'telegram', 'acc', 1, 1, 0, ?, 'canceled', 0, 1, 0, ?, ?, ?)
                            """,
                            (str(media_dir / "already_gone.bin"), now_iso, now_iso, now_iso),
                        )
                        empty_store._conn.commit()
                    else:
                        empty_store.upsert_media_file(
                            MediaFileRecord(
                                source=SOURCE_TELEGRAM,
                                account_id="acc",
                                chat_id=1,
                                message_id=1,
                                file_index=0,
                                file_path=str(media_dir / "missing_on_disk.jpg"),
                                file_size=10,
                            )
                        )

                    with self.assertRaisesRegex(
                        RuntimeError,
                        "Refusing destructive media cleanup against an empty archive",
                    ):
                        cleanup_media_files(empty_store, unreferenced_action="delete", dry_run=False)
                    self.assertTrue(keep_file.is_file())
                finally:
                    empty_store.close()


if __name__ == "__main__":
    unittest.main()
