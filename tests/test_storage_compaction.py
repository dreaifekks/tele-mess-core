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


class StorageCompactionTest(StorageArchiveTestBase):
    def test_daily_packages_cleanup_dry_runs_reconstruction_and_toctou_fencing(self) -> None:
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

    def test_cleanup_raw_json_dry_run_reports_all_category_eligibilities(self) -> None:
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

    def test_missing_or_empty_database_rejected_by_cli_and_cleanup_media(self) -> None:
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

    def test_missing_db_maintenance_cli_does_not_create_log_file(self) -> None:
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

    def test_resumed_daily_summary_job_over_6h_old_protects_pending_media(self) -> None:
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


if __name__ == "__main__":
    unittest.main()
