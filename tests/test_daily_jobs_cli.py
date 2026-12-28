from __future__ import annotations

import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from _daily_test_fixtures import DailyJobWorkerBase
from tele_mess_core.config import (
    AppConfig,
    DailyAiConfig,
    DailyAiFallbackConfig,
    DailyDeliveryConfig,
    DailyPackagingConfig,
)
from tele_mess_core.daily_jobs import (
    DELIVERY_MAX_ATTEMPTS,
    DailyJobWorker,
    enqueue_daily_summary_job,
    run_daily_summary_job_from_cli,
)
from tele_mess_core.models import (
    SOURCE_TELEGRAM,
    utc_now_iso,
)


class DailyJobCliTest(DailyJobWorkerBase):
    def test_standalone_cli_drains_other_report_on_failure_and_recovers_on_rerun(self) -> None:
        self.store.set_origin_important(SOURCE_TELEGRAM, "main", -1001, 0, True)
        delivery_config = AppConfig(
            storage=self.config.storage,
            telegram=self.config.telegram,
            server=self.config.server,
            logging=self.config.logging,
            daily=DailyPackagingConfig(
                output_dir=self.config.daily.output_dir,
                ai=self.config.daily.ai,
                delivery=DailyDeliveryConfig(enabled=True, account_id="main", origin_id=-9001),
            ),
        )
        fail_first = {"remaining": 1}
        sent_contents: list[tuple[str, int | None]] = []

        class FlakyRuntime:
            def __enter__(self) -> FlakyRuntime:
                return self

            def __exit__(self, *args: object) -> None:
                return None

            def call(self, account_id: str, operation: str, **kwargs: object) -> dict[str, object]:
                content = str(kwargs["content"])
                random_id = kwargs.get("random_id")
                if fail_first["remaining"] > 0:
                    fail_first["remaining"] -= 1
                    raise RuntimeError("temporary delivery failure")
                sent_contents.append((content, int(random_id) if random_id is not None else None))
                return {"status": "sent", "message_ids": [len(sent_contents)], "message_count": 1}

        job = enqueue_daily_summary_job(
            self.store,
            delivery_config,
            run_date="2026-07-03",
            timezone_name="UTC",
            scope={"account_id": "main"},
        )
        first = run_daily_summary_job_from_cli(
            self.store,
            delivery_config,
            job["job_id"],
            delivery_runtime_factory=lambda _cfg, _store, _ids: FlakyRuntime(),
        )
        self.assertEqual(first["status"], "completed")
        outbox_after_first = {
            row["content_kind"]: row
            for row in self.store.list_delivery_outbox(summary_run_id=first["summary_run_id"])
        }
        # Point summary must have been delivered even though important_summary entered retry.
        self.assertEqual(outbox_after_first["point_summary"]["status"], "sent")
        self.assertEqual(outbox_after_first["important_summary"]["status"], "retry")
        self.assertEqual(len(sent_contents), 1)

        # Re-running the same request recovers the remaining undelivered outbox without re-running AI.
        re_enqueued = enqueue_daily_summary_job(
            self.store,
            delivery_config,
            run_date="2026-07-03",
            timezone_name="UTC",
            scope={"account_id": "main"},
        )
        self.assertEqual(re_enqueued["job_id"], first["job_id"])
        second = run_daily_summary_job_from_cli(
            self.store,
            delivery_config,
            re_enqueued["job_id"],
            delivery_runtime_factory=lambda _cfg, _store, _ids: FlakyRuntime(),
        )
        self.assertEqual(second["status"], "completed")
        outbox_after_second = {
            row["content_kind"]: row
            for row in self.store.list_delivery_outbox(summary_run_id=second["summary_run_id"])
        }
        self.assertEqual(outbox_after_second["important_summary"]["status"], "sent")
        self.assertEqual(outbox_after_second["point_summary"]["status"], "sent")
        self.assertEqual(len(sent_contents), 2)
        self.assertIsNotNone(sent_contents[1][1])

    def test_waiting_cli_takes_over_after_lock_holder_exits(self) -> None:
        import time
        from tele_mess_core.daily_jobs import DAILY_WORKER_LOCK_FILENAME, DailyWorkerLock

        holder = DailyWorkerLock(self.root / DAILY_WORKER_LOCK_FILENAME, owner="other-service")
        self.assertTrue(holder.try_acquire())
        job = enqueue_daily_summary_job(
            self.store,
            self.config,
            run_date="2026-07-03",
            timezone_name="UTC",
            scope={"account_id": "main"},
        )

        def release_soon() -> None:
            time.sleep(0.15)
            holder.release()

        releaser = threading.Thread(target=release_soon, daemon=True)
        releaser.start()
        try:
            finished = run_daily_summary_job_from_cli(
                self.store,
                self.config,
                job["job_id"],
                timeout=5.0,
                poll_interval=0.02,
            )
        finally:
            holder.release()
            releaser.join(timeout=2)

        self.assertEqual(finished["status"], "completed")
        self.assertEqual(finished["attempt"], 1)

    def test_standalone_cli_stop_event_interrupts_and_requeues_job(self) -> None:
        from tele_mess_core.daily_jobs import DailyJobCliInterrupted

        entered = threading.Event()
        stop_event = threading.Event()
        job = enqueue_daily_summary_job(
            self.store,
            self.config,
            run_date="2026-07-03",
            timezone_name="UTC",
            scope={"account_id": "main"},
        )

        def blocking_package(*args: object, cancel_check: object = None, **kwargs: object) -> dict[str, object]:
            entered.set()
            assert callable(cancel_check)
            while True:
                cancel_check()
                stop_event.wait(0.02)

        def trigger_stop() -> None:
            if entered.wait(2.0):
                stop_event.set()

        stopper = threading.Thread(target=trigger_stop, daemon=True)
        stopper.start()
        try:
            with patch("tele_mess_core.daily_jobs.build_daily_package", side_effect=blocking_package):
                with self.assertRaises(DailyJobCliInterrupted):
                    run_daily_summary_job_from_cli(
                        self.store,
                        self.config,
                        job["job_id"],
                        timeout=5.0,
                        poll_interval=0.02,
                        stop_event=stop_event,
                    )
        finally:
            stopper.join(timeout=2)

        after = self.store.get_daily_summary_job(job["job_id"])
        assert after is not None
        self.assertEqual(after["status"], "queued")
        self.assertIsNone(after["worker_id"])

    def test_recovering_v19_run_with_legacy_outbox_publishes_legacy_delivery_metadata(self) -> None:
        import json as json_mod

        delivery_config = AppConfig(
            storage=self.config.storage,
            telegram=self.config.telegram,
            server=self.config.server,
            logging=self.config.logging,
            daily=DailyPackagingConfig(
                output_dir=self.config.daily.output_dir,
                ai=self.config.daily.ai,
                delivery=DailyDeliveryConfig(enabled=True, account_id="main", origin_id=-9001),
            ),
        )
        job = enqueue_daily_summary_job(
            self.store,
            delivery_config,
            run_date="2026-07-03",
            timezone_name="UTC",
            scope={"account_id": "main"},
        )
        with self.store._lock:
            self.store._conn.execute(
                """
                INSERT INTO delivery_outbox(
                  outbox_id, summary_run_id, job_id, account_id, origin_id, topic_id,
                  content_kind, chunk_index, chunk_count, content, status, attempts,
                  claim_token, send_random_id, created_at, updated_at
                )
                VALUES ('out_legacy_keep', 'sum_legacy_run', ?, 'main', -9001, 0,
                        'summary', 1, 1, 'legacy body', 'sent', 1, 1, 999, ?, ?)
                """,
                (job["job_id"], utc_now_iso(), utc_now_iso()),
            )
            self.store._conn.execute(
                "UPDATE daily_summary_jobs SET summary_run_id = 'sum_legacy_run' WHERE job_id = ?",
                (job["job_id"],),
            )
            self.store._conn.commit()

        worker = DailyJobWorker(self.store, delivery_config, telegram_runtime=None)
        completed = worker.run_once(job_id=job["job_id"])
        assert completed is not None
        self.assertEqual(completed["status"], "completed")
        summary_run = self.store.get_daily_summary_run("sum_legacy_run")
        assert summary_run is not None
        delivery_meta = summary_run["progress"]["delivery"]
        self.assertEqual(delivery_meta["outbox_ids"], ["out_legacy_keep"])
        self.assertEqual(delivery_meta["delivery_kinds"], ["summary"])
        self.assertEqual(delivery_meta["message_count"], 1)
        self.assertEqual(delivery_meta["status"], "sent")
        summary_json = json_mod.loads((Path(str(summary_run["output_dir"])) / "summary.json").read_text(encoding="utf-8"))
        self.assertEqual(summary_json["delivery"]["outbox_ids"], ["out_legacy_keep"])
        self.assertEqual(
            [row["outbox_id"] for row in self.store.list_delivery_outbox(summary_run_id="sum_legacy_run")],
            ["out_legacy_keep"],
        )

    def test_completed_job_delivery_recovery_waits_for_other_cli_lock_and_drains(self) -> None:
        import time
        from tele_mess_core.cli import _daily_cli_exit_code
        from tele_mess_core.daily_jobs import DAILY_WORKER_LOCK_FILENAME, DailyWorkerLock
        from tele_mess_core.models import DailySummaryJobRecord

        self.store.insert_daily_summary_job(
            DailySummaryJobRecord(
                job_id="job_done_undelivered",
                status="completed",
                summary_run_id="sum_done_undelivered",
                started_at=utc_now_iso(),
                finished_at=utc_now_iso(),
            )
        )
        self.store.persist_daily_summary_batch(
            [],
            [
                {
                    "outbox_id": "out_wait_cli_1",
                    "summary_run_id": "sum_done_undelivered",
                    "job_id": "job_done_undelivered",
                    "account_id": "main",
                    "origin_id": -9001,
                    "content_kind": "point_summary",
                    "chunk_index": 1,
                    "chunk_count": 1,
                    "content": "needs delivery",
                }
            ],
        )

        # Another CLI holds the lock for a different job: exit code must NOT treat this as service-owned!
        other_cli_lock = DailyWorkerLock(self.root / DAILY_WORKER_LOCK_FILENAME, owner="cli:other", mode="cli")
        self.assertTrue(other_cli_lock.try_acquire())
        try:
            self.assertEqual(
                _daily_cli_exit_code(
                    self.store,
                    self.config,
                    {"status": "completed", "job_id": "job_done_undelivered", "summary_run_id": "sum_done_undelivered"},
                ),
                1,
            )
        finally:
            other_cli_lock.release()

        # Re-acquire as another CLI, release after 0.15s, and verify recovering CLI waits and drains.
        self.assertTrue(other_cli_lock.try_acquire())
        sent: list[str] = []

        class OkRuntime:
            def __enter__(self) -> OkRuntime:
                return self

            def __exit__(self, *args: object) -> None:
                return None

            def call(self, account_id: str, operation: str, **kwargs: object) -> dict[str, object]:
                sent.append(str(kwargs["content"]))
                return {"status": "sent", "message_ids": [11], "message_count": 1}

        def release_soon() -> None:
            time.sleep(0.15)
            other_cli_lock.release()

        releaser = threading.Thread(target=release_soon, daemon=True)
        releaser.start()
        try:
            finished = run_daily_summary_job_from_cli(
                self.store,
                self.config,
                "job_done_undelivered",
                timeout=5.0,
                poll_interval=0.02,
                delivery_runtime_factory=lambda _cfg, _store, _ids: OkRuntime(),
            )
        finally:
            other_cli_lock.release()
            releaser.join(timeout=2)

        self.assertEqual(finished["status"], "completed")
        self.assertEqual(sent, ["needs delivery"])
        rows = self.store.list_delivery_outbox(summary_run_id="sum_done_undelivered")
        self.assertEqual(rows[0]["status"], "sent")

    def test_random_id_duplicate_on_last_attempt_retries_without_failing_trailing_chunks(self) -> None:
        from tele_mess_core.telegram.runtime import TelegramOperationError

        self.store.persist_daily_summary_batch(
            [],
            [
                {
                    "outbox_id": "out_dup_1",
                    "summary_run_id": "sum_dup",
                    "account_id": "main",
                    "origin_id": -9001,
                    "content_kind": "point_summary",
                    "chunk_index": 1,
                    "chunk_count": 2,
                    "content": "chunk 1",
                },
                {
                    "outbox_id": "out_dup_2",
                    "summary_run_id": "sum_dup",
                    "account_id": "main",
                    "origin_id": -9001,
                    "content_kind": "point_summary",
                    "chunk_index": 2,
                    "chunk_count": 2,
                    "content": "chunk 2",
                },
            ],
        )
        with self.store._lock:
            self.store._conn.execute(
                "UPDATE delivery_outbox SET attempts = ? WHERE outbox_id = 'out_dup_1'",
                (DELIVERY_MAX_ATTEMPTS - 1,),
            )
            self.store._conn.commit()
        initial_random_id = self.store.list_delivery_outbox(summary_run_id="sum_dup")[0]["send_random_id"]
        seen_random_ids: list[int] = []
        dup_once = {"value": True}

        class DupThenOkRuntime:
            def call(self, account_id: str, operation: str, **kwargs: object) -> dict[str, object]:
                seen_random_ids.append(int(kwargs["random_id"]))
                if dup_once["value"]:
                    dup_once["value"] = False
                    raise TelegramOperationError("random_id_duplicate", "RANDOM_ID_DUPLICATE")
                return {"status": "sent", "message_ids": [len(seen_random_ids)], "message_count": 1}

        worker = DailyJobWorker(self.store, self.config, telegram_runtime=DupThenOkRuntime())
        self.assertTrue(worker._deliver_pending_once(summary_run_id="sum_dup"))
        mid = {row["outbox_id"]: row for row in self.store.list_delivery_outbox(summary_run_id="sum_dup")}
        self.assertEqual(mid["out_dup_1"]["status"], "retry")
        self.assertEqual(mid["out_dup_1"]["attempts"], DELIVERY_MAX_ATTEMPTS - 1)
        self.assertEqual(mid["out_dup_1"]["send_random_id"], initial_random_id)
        self.assertEqual(mid["out_dup_2"]["status"], "pending")

        # After backoff clears, retry reuses exact same send_random_id and unblocks chunk 2.
        self.store.reset_retry_backoff_for_summary("sum_dup")
        self.assertTrue(worker._deliver_pending_once(summary_run_id="sum_dup"))
        self.assertTrue(worker._deliver_pending_once(summary_run_id="sum_dup"))
        self.assertFalse(worker._deliver_pending_once(summary_run_id="sum_dup"))
        final = {row["outbox_id"]: row for row in self.store.list_delivery_outbox(summary_run_id="sum_dup")}
        self.assertEqual(final["out_dup_1"]["status"], "sent")
        self.assertEqual(final["out_dup_2"]["status"], "sent")
        self.assertEqual(seen_random_ids[0], initial_random_id)
        self.assertEqual(seen_random_ids[1], initial_random_id)

    def test_standalone_cli_recovers_legacy_outbox_matched_by_job_id(self) -> None:
        from tele_mess_core.models import DailySummaryJobRecord

        self.store.insert_daily_summary_job(
            DailySummaryJobRecord(
                job_id="job_legacy_split",
                status="completed",
                summary_run_id="sum_new_ref",
                started_at=utc_now_iso(),
                finished_at=utc_now_iso(),
            )
        )
        with self.store._lock:
            self.store._conn.execute(
                """
                INSERT INTO delivery_outbox(
                  outbox_id, summary_run_id, job_id, account_id, origin_id, topic_id,
                  content_kind, chunk_index, chunk_count, content, status, attempts,
                  claim_token, send_random_id, created_at, updated_at
                )
                VALUES ('out_old_run_pending', 'sum_old_ref', 'job_legacy_split', 'main', -9001, 0,
                        'summary', 1, 1, 'legacy pending', 'pending', 0, 0, 555, ?, ?)
                """,
                (utc_now_iso(), utc_now_iso()),
            )
            self.store._conn.commit()
        sent: list[str] = []

        class OkRuntime:
            def __enter__(self) -> OkRuntime:
                return self

            def __exit__(self, *args: object) -> None:
                return None

            def call(self, account_id: str, operation: str, **kwargs: object) -> dict[str, object]:
                sent.append(str(kwargs["content"]))
                return {"status": "sent", "message_ids": [90], "message_count": 1}

        run_daily_summary_job_from_cli(
            self.store,
            self.config,
            "job_legacy_split",
            delivery_runtime_factory=lambda _cfg, _store, _ids: OkRuntime(),
        )
        self.assertEqual(sent, ["legacy pending"])
        rows = self.store.list_delivery_outbox(job_id="job_legacy_split")
        self.assertEqual(rows[0]["status"], "sent")

    def test_standalone_cli_releases_lock_while_waiting_on_future_retry_at(self) -> None:
        import time
        from datetime import datetime, timedelta, timezone
        from tele_mess_core.daily_jobs import DAILY_WORKER_LOCK_FILENAME, DailyJobCliInterrupted, DailyWorkerLock
        from tele_mess_core.models import DailySummaryJobRecord

        future_retry_at = (datetime.now(timezone.utc) + timedelta(minutes=20)).isoformat()
        self.store.insert_daily_summary_job(
            DailySummaryJobRecord(
                job_id="job_delayed_retry",
                status="queued",
                retry_at=future_retry_at,
                retry_count=1,
                started_at=utc_now_iso(),
            )
        )
        stop_event = threading.Event()
        errors: list[BaseException] = []

        def run_cli() -> None:
            try:
                run_daily_summary_job_from_cli(
                    self.store,
                    self.config,
                    "job_delayed_retry",
                    timeout=5.0,
                    poll_interval=0.05,
                    stop_event=stop_event,
                )
            except DailyJobCliInterrupted:
                pass
            except BaseException as exc:
                errors.append(exc)

        cli_thread = threading.Thread(target=run_cli, daemon=True)
        cli_thread.start()
        service_lock = DailyWorkerLock(self.root / DAILY_WORKER_LOCK_FILENAME, owner="core:test", mode="service")
        try:
            acquired = False
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                if service_lock.try_acquire():
                    acquired = True
                    break
                time.sleep(0.02)
            self.assertTrue(acquired, "CLI held .daily-worker.lock while waiting on future retry_at")
        finally:
            stop_event.set()
            cli_thread.join(timeout=2.0)
            service_lock.release()
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
