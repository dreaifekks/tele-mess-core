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


class ArchiveLeasesAndQueuesTest(unittest.TestCase):
    def test_v20_upgrade_refuses_while_v19_writer_connection_is_open(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "v19_live.db"
            v19_conn = sqlite3.connect(str(db_path))
            v19_conn.execute("PRAGMA journal_mode = WAL")
            v19_conn.executescript(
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
                PRAGMA user_version = 19;
                """
            )
            v19_conn.commit()
            store = ArchiveStore(db_path)
            try:
                with self.assertRaisesRegex(RuntimeError, "stop running services before upgrading"):
                    store.initialize()
                # Existing v19 writer's ON CONFLICT clause continues to work untouched.
                v19_conn.execute(
                    """
                    INSERT INTO delivery_outbox(
                      outbox_id, summary_run_id, job_id, account_id, origin_id, topic_id,
                      chunk_index, chunk_count, content, status, attempts, created_at, updated_at
                    ) VALUES (
                      'out_v19_live', 'sum_live', 'job_live', 'main', -9001, 0,
                      1, 1, 'live v19 write', 'pending', 0, '2026-07-03T00:00:00+00:00', '2026-07-03T00:00:00+00:00'
                    )
                    ON CONFLICT(summary_run_id, account_id, origin_id, topic_id, chunk_index) DO NOTHING
                    """
                )
                v19_conn.commit()
                v19_conn.close()

                # Once the v19 service closes its connection, upgrade succeeds cleanly.
                store.initialize()
                self.assertEqual(store.state()["schema_version"], SCHEMA_VERSION)
                rows = store.list_delivery_outbox(summary_run_id="sum_live")
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]["content_kind"], "summary")
            finally:
                try:
                    v19_conn.close()
                except Exception:
                    pass
                store.close()

    def test_expired_lease_cannot_renew_publish_or_claim_outbox_without_successor(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = ArchiveStore(Path(tmp) / "archive.db")
            store.initialize()
            try:
                store.insert_daily_summary_job(
                    DailySummaryJobRecord(
                        job_id="job_exp",
                        status="running",
                        worker_id="stale",
                        lease_until="2026-07-03T00:05:00+00:00",
                        attempt=1,
                        started_at="2026-07-03T00:00:00+00:00",
                    )
                )
                expired_now = "2026-07-03T00:06:00+00:00"
                self.assertFalse(
                    store.renew_daily_summary_job_lease(
                        "job_exp",
                        "stale",
                        1,
                        now=expired_now,
                        lease_until="2026-07-03T00:16:00+00:00",
                    )
                )
                self.assertFalse(
                    store.update_daily_summary_job_progress(
                        "job_exp",
                        "stale",
                        1,
                        progress={"phase": "running", "label": "late"},
                        lease_until="2026-07-03T00:16:00+00:00",
                        now=expired_now,
                    )
                )
                self.assertIsNone(
                    store.upsert_daily_summary_run_for_job(
                        DailySummaryRunRecord(
                            run_id="sum_exp",
                            status="completed",
                            package_run_id="pkg_exp",
                            date="2026-07-03",
                            timezone="UTC",
                            scope_json="{}",
                            output_dir=tmp,
                        ),
                        job_id="job_exp",
                        worker_id="stale",
                        attempt=1,
                        now=expired_now,
                    )
                )
                self.assertIsNone(
                    store.publish_daily_summary(
                        DailySummaryRunRecord(
                            run_id="sum_exp",
                            status="completed",
                            package_run_id="pkg_exp",
                            date="2026-07-03",
                            timezone="UTC",
                            scope_json="{}",
                            output_dir=tmp,
                        ),
                        [],
                        [
                            {
                                "outbox_id": "out_exp_1",
                                "summary_run_id": "sum_exp",
                                "job_id": "job_exp",
                                "account_id": "main",
                                "origin_id": -9001,
                                "content_kind": "point_summary",
                                "chunk_index": 1,
                                "chunk_count": 1,
                                "content": "late publish",
                            }
                        ],
                        job_owner=("job_exp", "stale", 1),
                        now=expired_now,
                    )
                )
                self.assertEqual(store.list_delivery_outbox(summary_run_id="sum_exp"), [])

                store.persist_daily_summary_batch(
                    [],
                    [
                        {
                            "outbox_id": "out_exp_existing",
                            "summary_run_id": "sum_exp",
                            "job_id": "job_exp",
                            "account_id": "main",
                            "origin_id": -9001,
                            "content_kind": "point_summary",
                            "chunk_index": 1,
                            "chunk_count": 1,
                            "content": "existing",
                        }
                    ],
                )
                self.assertIsNone(
                    store.claim_delivery_outbox(
                        now=expired_now,
                        stale_before="2026-07-03T00:01:00+00:00",
                        summary_run_id="sum_exp",
                        job_owner=("job_exp", "stale", 1),
                    )
                )
                self.assertFalse(
                    store.finish_daily_summary_job(
                        "job_exp",
                        "stale",
                        1,
                        status="completed",
                        progress={"phase": "completed", "label": "completed"},
                        now=expired_now,
                    )
                )
            finally:
                store.close()

    def test_cancel_request_does_not_overwrite_completed_job_or_delete_its_outbox(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = ArchiveStore(Path(tmp) / "archive.db")
            store.initialize()
            try:
                store.insert_daily_summary_job(
                    DailySummaryJobRecord(
                        job_id="job_done",
                        status="completed",
                        summary_run_id="sum_done",
                        started_at="2026-07-03T00:00:00+00:00",
                        finished_at="2026-07-03T00:01:00+00:00",
                    )
                )
                store.persist_daily_summary_batch(
                    [],
                    [
                        {
                            "outbox_id": "out_done_1",
                            "summary_run_id": "sum_done",
                            "job_id": "job_done",
                            "account_id": "main",
                            "origin_id": -9001,
                            "content_kind": "point_summary",
                            "chunk_index": 1,
                            "chunk_count": 1,
                            "content": "pending retry",
                        }
                    ],
                )
                after = store.request_daily_summary_job_cancel("job_done")
                assert after is not None
                self.assertEqual(after["status"], "completed")
                self.assertIsNone(after["cancel_requested_at"])
                self.assertEqual(len(store.list_delivery_outbox(summary_run_id="sum_done")), 1)
            finally:
                store.close()

    def test_outbox_release_keeps_monotonic_claim_token_and_rejects_stale_ack(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = ArchiveStore(Path(tmp) / "archive.db")
            store.initialize()
            try:
                store.persist_daily_summary_batch(
                    [],
                    [
                        {
                            "outbox_id": "out_tok_1",
                            "summary_run_id": "sum_tok",
                            "account_id": "main",
                            "origin_id": -9001,
                            "content_kind": "point_summary",
                            "chunk_index": 1,
                            "chunk_count": 1,
                            "content": "chunk",
                        }
                    ],
                )
                first = store.claim_delivery_outbox(
                    now="2026-07-03T00:00:01+00:00",
                    stale_before="2026-07-02T23:55:00+00:00",
                )
                assert first is not None
                self.assertEqual(first["attempts"], 1)
                self.assertEqual(first["claim_token"], 1)

                self.assertTrue(
                    store.release_delivery_outbox(
                        "out_tok_1",
                        error="stopping",
                        now="2026-07-03T00:00:02+00:00",
                        expected_claim_token=1,
                    )
                )
                second = store.claim_delivery_outbox(
                    now="2026-07-03T00:00:03+00:00",
                    stale_before="2026-07-02T23:55:00+00:00",
                )
                assert second is not None
                self.assertEqual(second["attempts"], 1)
                self.assertEqual(second["claim_token"], 2)

                # Late ack from first claim (token=1) must be rejected while token=2 owns the row.
                self.assertFalse(
                    store.complete_delivery_outbox(
                        "out_tok_1",
                        message_id=101,
                        now="2026-07-03T00:00:04+00:00",
                        expected_claim_token=1,
                    )
                )
                self.assertTrue(
                    store.complete_delivery_outbox(
                        "out_tok_1",
                        message_id=202,
                        now="2026-07-03T00:00:05+00:00",
                        expected_claim_token=2,
                    )
                )
                final = store.list_delivery_outbox(summary_run_id="sum_tok")[0]
                self.assertEqual(final["status"], "sent")
                self.assertEqual(final["message_id"], 202)
            finally:
                store.close()

    def test_publish_and_renew_evaluate_lease_expiry_after_acquiring_write_lock(self) -> None:
        import threading
        import time
        from datetime import datetime, timedelta, timezone

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "lock_expiry.db"
            store = ArchiveStore(db_path)
            store.initialize()
            try:
                now_dt = datetime.now(timezone.utc)
                lease_until = (now_dt + timedelta(milliseconds=150)).isoformat()
                store.insert_daily_summary_job(
                    DailySummaryJobRecord(
                        job_id="job_lock_exp",
                        status="running",
                        worker_id="stale",
                        lease_until=lease_until,
                        attempt=1,
                        started_at=now_dt.isoformat(),
                    )
                )
                blocker = sqlite3.connect(str(db_path), isolation_level=None, check_same_thread=False)
                blocker.execute("BEGIN IMMEDIATE")

                def release_after_expiry() -> None:
                    time.sleep(0.30)
                    blocker.execute("ROLLBACK")
                    blocker.close()

                releaser = threading.Thread(target=release_after_expiry, daemon=True)
                releaser.start()
                try:
                    # Call starts BEFORE lease_until, but write lock is granted AFTER lease_until.
                    published = store.publish_daily_summary(
                        DailySummaryRunRecord(
                            run_id="sum_lock_exp",
                            status="completed",
                            package_run_id="pkg_lock_exp",
                            date="2026-07-03",
                            timezone="UTC",
                            scope_json="{}",
                            output_dir=tmp,
                        ),
                        [],
                        [
                            {
                                "outbox_id": "out_lock_exp_1",
                                "summary_run_id": "sum_lock_exp",
                                "job_id": "job_lock_exp",
                                "account_id": "main",
                                "origin_id": -9001,
                                "content_kind": "point_summary",
                                "chunk_index": 1,
                                "chunk_count": 1,
                                "content": "late publish",
                            }
                        ],
                        job_owner=("job_lock_exp", "stale", 1),
                    )
                    self.assertIsNone(published)
                    self.assertEqual(store.list_delivery_outbox(summary_run_id="sum_lock_exp"), [])
                    self.assertFalse(
                        store.renew_daily_summary_job_lease(
                            "job_lock_exp",
                            "stale",
                            1,
                            lease_seconds=60.0,
                        )
                    )
                finally:
                    releaser.join(timeout=2)
            finally:
                store.close()

    def test_intermediate_v20_without_claim_token_repairs_on_initialize(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "v20_partial.db"
            store = ArchiveStore(db_path)
            store.initialize()
            store.close()
            # Simulate a pre-claim_token v20 delivery_outbox table.
            conn = sqlite3.connect(str(db_path))
            conn.executescript(
                """
                DROP TRIGGER IF EXISTS delivery_outbox_validate_insert;
                DROP TRIGGER IF EXISTS delivery_outbox_validate_update;
                DROP TABLE delivery_outbox;
                CREATE TABLE delivery_outbox (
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
                  message_id INTEGER,
                  last_error TEXT,
                  next_attempt_at TEXT,
                  created_at TEXT NOT NULL,
                  updated_at TEXT NOT NULL,
                  sent_at TEXT,
                  UNIQUE(summary_run_id, account_id, origin_id, topic_id, content_kind, chunk_index)
                );
                INSERT INTO delivery_outbox(
                  outbox_id, summary_run_id, account_id, origin_id, content_kind,
                  chunk_index, chunk_count, content, status, attempts, created_at, updated_at
                ) VALUES
                (
                  'out_partial_1', 'sum_partial', 'main', -9001, 'point_summary',
                  1, 1, 'hello', 'pending', 0, '2026-07-03T00:00:00+00:00', '2026-07-03T00:00:00+00:00'
                ),
                (
                  'out_partial_sending', 'sum_partial_s', 'main', -9001, 'point_summary',
                  1, 2, 'in flight', 'sending', 1, '2026-07-03T00:00:00+00:00', '2026-07-03T00:00:00+00:00'
                ),
                (
                  'out_partial_sending_2', 'sum_partial_s', 'main', -9001, 'point_summary',
                  2, 2, 'trailing', 'pending', 0, '2026-07-03T00:00:00+00:00', '2026-07-03T00:00:00+00:00'
                ),
                (
                  'out_partial_retry', 'sum_partial_r', 'main', -9001, 'point_summary',
                  1, 1, 'attempted retry', 'retry', 1, '2026-07-03T00:00:00+00:00', '2026-07-03T00:00:00+00:00'
                );
                """
            )
            conn.commit()
            conn.close()

            reopened = ArchiveStore(db_path)
            try:
                # Inject an interruption mid-repair; transaction must roll back and next initialize must finish it.
                with patch(
                    "tele_mess_core.archive.migrations.outbox_send_random_id",
                    side_effect=RuntimeError("interrupted backfill"),
                ):
                    with self.assertRaisesRegex(RuntimeError, "interrupted backfill"):
                        reopened.initialize()

                reopened.initialize()
                by_id = {row["outbox_id"]: row for row in reopened.list_delivery_outbox()}
                self.assertEqual(by_id["out_partial_1"]["status"], "pending")
                self.assertEqual(by_id["out_partial_1"]["claim_token"], 0)
                self.assertIsNotNone(by_id["out_partial_1"]["send_random_id"])
                self.assertEqual(by_id["out_partial_sending"]["status"], "failed")
                self.assertEqual(by_id["out_partial_sending_2"]["status"], "failed")
                self.assertEqual(by_id["out_partial_retry"]["status"], "failed")
                self.assertTrue(all(row["send_random_id"] is not None for row in by_id.values()))
            finally:
                reopened.close()

    def test_intermediate_v20_repair_refuses_while_old_connection_is_open(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "v20_live_old.db"
            store = ArchiveStore(db_path)
            store.initialize()
            store.close()
            old_conn = sqlite3.connect(str(db_path))
            old_conn.executescript(
                """
                DROP TRIGGER IF EXISTS delivery_outbox_validate_insert;
                DROP TRIGGER IF EXISTS delivery_outbox_validate_update;
                DROP TABLE delivery_outbox;
                CREATE TABLE delivery_outbox (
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
                  message_id INTEGER,
                  last_error TEXT,
                  next_attempt_at TEXT,
                  created_at TEXT NOT NULL,
                  updated_at TEXT NOT NULL,
                  sent_at TEXT,
                  UNIQUE(summary_run_id, account_id, origin_id, topic_id, content_kind, chunk_index)
                );
                """
            )
            old_conn.commit()
            reopened = ArchiveStore(db_path)
            try:
                with self.assertRaisesRegex(RuntimeError, "stop running services before upgrading"):
                    reopened.initialize()
                old_conn.close()
                reopened.initialize()
                self.assertTrue(reopened._has_column("delivery_outbox", "claim_token"))
                self.assertTrue(reopened._has_column("delivery_outbox", "send_random_id"))
            finally:
                try:
                    old_conn.close()
                except Exception:
                    pass
                reopened.close()

    def test_v21_upgrade_creates_media_download_jobs_and_refuses_while_v20_open(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "v20_upgrade.db"
            store = ArchiveStore(db_path)
            store.initialize()
            store.close()
            old_conn = sqlite3.connect(str(db_path))
            old_conn.executescript(
                """
                DROP TRIGGER IF EXISTS media_download_jobs_validate_insert;
                DROP TRIGGER IF EXISTS media_download_jobs_validate_update;
                DROP TABLE IF EXISTS media_download_jobs;
                UPDATE meta SET value = '20' WHERE key = 'schema_version';
                PRAGMA user_version = 20;
                """
            )
            old_conn.commit()
            reopened = ArchiveStore(db_path)
            try:
                with self.assertRaisesRegex(RuntimeError, "stop running services before upgrading"):
                    reopened.initialize()
                old_conn.close()
                reopened.initialize()
                self.assertEqual(reopened.state()["schema_version"], SCHEMA_VERSION)
                self.assertEqual(reopened.state()["media_download_pending"], 0)
                self.assertEqual(reopened.state()["media_download_failed"], 0)
                self.assertTrue(reopened._has_table("media_download_jobs"))
                # Validation triggers reject invalid status and negative attempts.
                with self.assertRaises(sqlite3.IntegrityError):
                    reopened._conn.execute(
                        """
                        INSERT INTO media_download_jobs(
                          job_id, source, account_id, chat_id, message_id, status,
                          attempts, max_attempts, claim_token, created_at, updated_at
                        )
                        VALUES ('bad1', 'telegram', 'main', -1, 1, 'bogus', 0, 8, 0, '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00')
                        """
                    )
                if reopened._conn.in_transaction:
                    reopened._conn.rollback()
            finally:
                try:
                    old_conn.close()
                except Exception:
                    pass
                reopened.close()

    def test_media_download_job_lifecycle_stale_recovery_and_monotonic_claim_token(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = ArchiveStore(Path(tmp) / "media_jobs.db")
            store.initialize()
            try:
                now = utc_now_iso()
                store.set_backup_policy(
                    BackupPolicyRecord(SOURCE_TELEGRAM, "main", -2001, enabled=True, download_media=True)
                )
                for mid in (1, 2):
                    store.upsert_message(
                        MessageRecord(
                            source=SOURCE_TELEGRAM,
                            account_id="main",
                            chat_id=-2001,
                            message_id=mid,
                            sent_at=now,
                            ingested_at=now,
                            text=f"media {mid}",
                            has_media=True,
                            media_kind="MessageMediaDocument",
                        ),
                        event_type="new",
                    )

                job1 = store.enqueue_media_download_job(
                    account_id="main",
                    chat_id=-2001,
                    message_id=1,
                    max_attempts=2,
                )
                assert job1 is not None
                # Idempotent re-enqueue returns the existing row without duplicating.
                job1_dup = store.enqueue_media_download_job(
                    account_id="main",
                    chat_id=-2001,
                    message_id=1,
                    max_attempts=2,
                )
                assert job1_dup is not None
                self.assertEqual(job1["job_id"], job1_dup["job_id"])
                self.assertEqual(store.state()["media_download_pending"], 1)

                claimed1 = store.claim_media_download_job("main")
                assert claimed1 is not None
                self.assertEqual(claimed1["status"], "downloading")
                self.assertEqual(claimed1["attempts"], 1)
                self.assertEqual(claimed1["claim_token"], 1)

                # Release preserves attempt budget without decrementing claim_token.
                self.assertTrue(
                    store.release_media_download_job(
                        claimed1["job_id"],
                        expected_claim_token=1,
                    )
                )
                released = store.get_media_download_job(claimed1["job_id"])
                assert released is not None
                self.assertEqual(released["status"], "retry")
                self.assertEqual(released["attempts"], 0)
                self.assertEqual(released["claim_token"], 1)

                # Next claim increments claim_token to 2; stale token 1 is rejected on complete_media_download_with_file.
                claimed2 = store.claim_media_download_job("main")
                assert claimed2 is not None
                self.assertEqual(claimed2["claim_token"], 2)
                self.assertEqual(claimed2["attempts"], 1)
                prepared_called = False

                def _should_not_run() -> MediaFileRecord:
                    nonlocal prepared_called
                    prepared_called = True
                    return MediaFileRecord(
                        source=SOURCE_TELEGRAM,
                        account_id="main",
                        chat_id=-2001,
                        message_id=1,
                        file_path="/tmp/never.bin",
                    )

                outcome, published = store.complete_media_download_with_file(
                    job_id=claimed2["job_id"],
                    expected_claim_token=1,
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=-2001,
                    prepare_media=_should_not_run,
                )
                self.assertEqual(outcome, "stale_claim")
                self.assertIsNone(published)
                self.assertFalse(prepared_called)
                self.assertFalse(store._conn.in_transaction)

                # Backdate updated_at to simulate stale lease recovery (attempt 1 -> 2), then exhaust at max_attempts=2.
                old_ts = "2020-01-01T00:00:00+00:00"
                store._conn.execute(
                    "UPDATE media_download_jobs SET updated_at = ? WHERE job_id = ?",
                    (old_ts, claimed2["job_id"]),
                )
                store._conn.commit()
                recovered = store.claim_media_download_job("main", stale_seconds=60.0)
                assert recovered is not None
                self.assertEqual(recovered["claim_token"], 3)
                self.assertEqual(recovered["attempts"], 2)

                # Another stale timeout at attempts == max_attempts transitions to failed instead of retrying forever.
                store._conn.execute(
                    "UPDATE media_download_jobs SET updated_at = ? WHERE job_id = ?",
                    (old_ts, recovered["job_id"]),
                )
                store._conn.commit()
                self.assertIsNone(store.claim_media_download_job("main", stale_seconds=60.0))
                exhausted = store.get_media_download_job(recovered["job_id"])
                assert exhausted is not None
                self.assertEqual(exhausted["status"], "failed")
                self.assertEqual(store.state()["media_download_pending"], 0)
                self.assertEqual(store.state()["media_download_failed"], 1)

                # delete_management_account cleans up media_download_jobs for that account.
                store.enqueue_media_download_job(account_id="main", chat_id=-2001, message_id=2)
                self.assertEqual(len(store.list_media_download_jobs(account_id="main")), 2)
                store.delete_management_account(SOURCE_TELEGRAM, "main")
                self.assertEqual(store.list_media_download_jobs(account_id="main"), [])
            finally:
                store.close()

    def test_intermediate_v21_without_replace_and_pending_columns_repairs_on_initialize(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "v21_intermediate.db"
            store = ArchiveStore(db_path)
            store.initialize()
            store.close()
            old_conn = sqlite3.connect(str(db_path))
            old_conn.executescript(
                """
                DROP TRIGGER IF EXISTS media_download_jobs_validate_insert;
                DROP TRIGGER IF EXISTS media_download_jobs_validate_update;
                DROP TABLE media_download_jobs;
                CREATE TABLE media_download_jobs (
                  job_id TEXT PRIMARY KEY,
                  source TEXT NOT NULL DEFAULT 'telegram',
                  account_id TEXT NOT NULL,
                  chat_id INTEGER NOT NULL,
                  message_id INTEGER NOT NULL,
                  topic_id INTEGER NOT NULL DEFAULT 0,
                  media_kind TEXT,
                  is_sticker_like INTEGER NOT NULL DEFAULT 0,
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
                """
            )
            old_conn.commit()
            reopened = ArchiveStore(db_path)
            try:
                with self.assertRaisesRegex(RuntimeError, "stop running services before upgrading"):
                    reopened.initialize()
                old_conn.close()
                reopened.initialize()
                self.assertTrue(reopened._has_column("media_download_jobs", "replace_existing"))
                self.assertTrue(reopened._has_column("media_download_jobs", "target_edited_at"))
                self.assertTrue(reopened._has_column("media_download_jobs", "pending_file_path"))
                job = reopened.enqueue_media_download_job(account_id="main", chat_id=-2009, message_id=1)
                self.assertIsNotNone(job)
            finally:
                try:
                    old_conn.close()
                except Exception:
                    pass
                reopened.close()

    def test_v22_performance_indexes_query_plans_and_idle_claim_fast_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "v22_perf.db"
            store = ArchiveStore(db_path)
            store.initialize()
            store.close()
            # Simulate a v21 database without v22 indexes and verify smooth upgrade.
            v21_conn = sqlite3.connect(str(db_path))
            v21_conn.executescript(
                """
                DROP INDEX IF EXISTS idx_media_files_file_path;
                DROP INDEX IF EXISTS idx_media_download_jobs_downloading;
                DROP INDEX IF EXISTS idx_media_download_jobs_pending_path;
                UPDATE meta SET value = '21' WHERE key = 'schema_version';
                PRAGMA user_version = 21;
                """
            )
            v21_conn.commit()
            v21_conn.close()

            upgraded = ArchiveStore(db_path)
            writer = sqlite3.connect(str(db_path), timeout=0.2)
            try:
                upgraded.initialize()
                self.assertEqual(upgraded.state()["schema_version"], SCHEMA_VERSION)
                self.assertEqual(upgraded._conn.execute("PRAGMA synchronous").fetchone()[0], 1)

                # Verify all hot-path queries hit the new indexes instead of table scans.
                plan_media_path = " ".join(
                    str(row[3])
                    for row in upgraded._conn.execute(
                        "EXPLAIN QUERY PLAN SELECT 1 FROM media_files WHERE file_path = '/tmp/x' LIMIT 1"
                    ).fetchall()
                )
                self.assertIn("idx_media_files_file_path", plan_media_path)

                plan_pending_path = " ".join(
                    str(row[3])
                    for row in upgraded._conn.execute(
                        "EXPLAIN QUERY PLAN SELECT 1 FROM media_download_jobs "
                        "WHERE pending_file_path = '/tmp/x' AND job_id != 'j1' LIMIT 1"
                    ).fetchall()
                )
                self.assertIn("idx_media_download_jobs_pending_path", plan_pending_path)

                plan_downloading = " ".join(
                    str(row[3])
                    for row in upgraded._conn.execute(
                        "EXPLAIN QUERY PLAN SELECT * FROM media_download_jobs "
                        "WHERE source = 'telegram' AND account_id = 'main' "
                        "AND status = 'downloading' AND updated_at <= '2026-01-01T00:00:00+00:00' "
                        "AND attempts < max_attempts LIMIT 1"
                    ).fetchall()
                )
                self.assertIn("idx_media_download_jobs_downloading", plan_downloading)

                # Seed completed + future retry jobs and hold a write lock on a second connection.
                for idx in range(50):
                    j = upgraded.enqueue_media_download_job(account_id="main", chat_id=-2020, message_id=idx + 1)
                    assert j is not None
                    claimed = upgraded.claim_media_download_job("main")
                    assert claimed is not None
                    upgraded.complete_media_download_job(
                        str(claimed["job_id"]),
                        expected_claim_token=int(claimed["claim_token"]),
                    )
                future_job = upgraded.enqueue_media_download_job(account_id="main", chat_id=-2020, message_id=999)
                assert future_job is not None
                future_claimed = upgraded.claim_media_download_job("main")
                assert future_claimed is not None
                upgraded.retry_media_download_job(
                    str(future_claimed["job_id"]),
                    error="later",
                    error_code="later",
                    next_attempt_at="2099-01-01T00:00:00+00:00",
                    expected_claim_token=int(future_claimed["claim_token"]),
                )

                # Idle claim fast-path must NOT acquire BEGIN IMMEDIATE even while another writer holds the write lock.
                writer.execute("BEGIN IMMEDIATE")
                self.assertIsNone(upgraded.claim_media_download_job("main", stale_seconds=300.0))
                writer.rollback()

                # Verify exact earliest-due ordering across timed retry, immediate pending, and stale downloading.
                j_retry = upgraded.enqueue_media_download_job(account_id="main", chat_id=-2021, message_id=1)
                j_pending = upgraded.enqueue_media_download_job(account_id="main", chat_id=-2021, message_id=2)
                j_stale = upgraded.enqueue_media_download_job(account_id="main", chat_id=-2021, message_id=3)
                assert j_retry and j_pending and j_stale
                upgraded._conn.execute(
                    "UPDATE media_download_jobs SET status = 'retry', next_attempt_at = '2026-01-01T00:00:02+00:00', "
                    "created_at = '2026-01-01T00:00:05+00:00' WHERE job_id = ?",
                    (j_retry["job_id"],),
                )
                upgraded._conn.execute(
                    "UPDATE media_download_jobs SET status = 'pending', next_attempt_at = NULL, "
                    "created_at = '2026-01-01T00:00:03+00:00' WHERE job_id = ?",
                    (j_pending["job_id"],),
                )
                upgraded._conn.execute(
                    "UPDATE media_download_jobs SET status = 'downloading', attempts = 1, max_attempts = 4, "
                    "next_attempt_at = NULL, created_at = '2026-01-01T00:00:01+00:00', "
                    "updated_at = '2020-01-01T00:00:00+00:00' WHERE job_id = ?",
                    (j_stale["job_id"],),
                )
                upgraded._conn.commit()

                order = []
                for _ in range(3):
                    c = upgraded.claim_media_download_job("main", stale_seconds=60.0)
                    assert c is not None
                    order.append(c["job_id"])
                    upgraded.complete_media_download_job(str(c["job_id"]), expected_claim_token=int(c["claim_token"]))
                self.assertEqual(order, [j_stale["job_id"], j_retry["job_id"], j_pending["job_id"]])
            finally:
                if writer.in_transaction:
                    writer.rollback()
                writer.close()
                upgraded.close()


if __name__ == "__main__":
    unittest.main()
