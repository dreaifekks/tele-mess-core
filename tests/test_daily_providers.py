from __future__ import annotations

import io
import json
import shlex
import subprocess
import sys
import time
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from _daily_test_fixtures import DailyTestBase
from tele_mess_core.cli import main
from tele_mess_core.codex_limits import CodexRateLimitStatus
from tele_mess_core.config import (
    AppConfig,
    DailyAiConfig,
    DailyAiFallbackConfig,
    DailyPackagingConfig,
)
from tele_mess_core.daily import (
    AiProviderError,
    AiProviderResult,
    AiProviderRuntimeState,
    DailyJobInterrupted,
    _codex_provider_error,
    _daily_ai_work_dir,
    _expand_command,
    _run_codex_provider,
    _run_openai_fallback_provider,
    _run_summary_provider,
    build_daily_package,
    run_daily_summary,
)
from tele_mess_core.daily_jobs import DailyJobWorker
from tele_mess_core.models import (
    BackupPolicyRecord,
    MessageRecord,
    OriginRecord,
    SOURCE_TELEGRAM,
    utc_now_iso,
)


class DailyProviderTest(DailyTestBase):
    def test_worker_interruption_leaves_package_run_resumable(self) -> None:
        checks = 0

        def interrupt_after_start() -> None:
            nonlocal checks
            checks += 1
            if checks > 1:
                raise DailyJobInterrupted("worker stopping")

        run_id = "pkg_interrupted"
        with self.assertRaises(DailyJobInterrupted):
            build_daily_package(
                self.store,
                self.config,
                run_date="2026-07-03",
                timezone_name="UTC",
                run_id=run_id,
                cancel_check=interrupt_after_start,
            )

        package = self.store.get_daily_package_run(run_id)
        assert package is not None
        self.assertEqual(package["status"], "running")
        self.assertIsNone(package["finished_at"])

    def test_worker_interruption_does_not_fail_summary_run(self) -> None:
        package = build_daily_package(
            self.store,
            self.config,
            run_date="2026-07-03",
            timezone_name="UTC",
        )
        checks = 0

        def interrupt_after_start() -> None:
            nonlocal checks
            checks += 1
            if checks > 1:
                raise DailyJobInterrupted("worker stopping")

        run_id = "sum_interrupted"
        with self.assertRaises(DailyJobInterrupted):
            run_daily_summary(
                self.store,
                self.config,
                package_run_id=str(package["run_id"]),
                run_id=run_id,
                cancel_check=interrupt_after_start,
            )

        summary = self.store.get_daily_summary_run(run_id)
        assert summary is not None
        self.assertEqual(summary["status"], "running")
        self.assertIsNone(summary["error"])
        self.assertIsNone(summary["finished_at"])

    def test_structured_points_are_persisted_for_normal_and_important_origins(self) -> None:
        self._configure_main_account()
        self._origin(-9001, "Normal Source", "normal,info")
        self._origin(-9002, "Important Source", "alert,info", important=True)
        for chat_id, message_id, sent_at, permalink in (
            (-9001, 11, "2026-07-03T01:05:00+00:00", "https://t.me/normal_source/11"),
            (-9002, 22, "2026-07-03T02:15:00+00:00", "https://t.me/important_source/22"),
        ):
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=chat_id,
                    message_id=message_id,
                    sent_at=sent_at,
                    ingested_at=utc_now_iso(),
                    text=f"structured payload {message_id}",
                    permalink=permalink,
                ),
                event_type="new",
            )

        package = build_daily_package(
            self.store,
            self.config,
            run_date="2026-07-03",
            timezone_name="UTC",
            scope={"account_id": "main"},
        )
        fake_config, fake_log = self._structured_ai_config(delivery=True)

        summary = run_daily_summary(self.store, fake_config, package_run_id=package["run_id"])

        self.assertEqual(summary["status"], "completed")
        calls = self._structured_provider_calls(fake_log)
        tasks = [item["task"] for item in calls]
        point_calls = [item for item in calls if item["task"] == "message_point_extraction"]
        self.assertEqual({item["origin"]["origin_id"] for item in point_calls}, {-9001, -9002})
        self.assertTrue(all("--output-schema" in item["args"] for item in point_calls))
        self.assertIn("important_origin_analysis", tasks)
        self.assertIn("important_daily_summary", tasks)
        self.assertIn("daily_point_summary", tasks)
        self.assertEqual(
            next(item for item in calls if item["task"] == "daily_point_summary")["persisted_point_count"],
            0,
        )
        self.assertNotIn("normal_origin_key_extraction", tasks)
        self.assertNotIn("normal_group_analysis", tasks)
        self.assertNotIn("final_daily_summary", tasks)

        points = self.store.list_daily_message_points(run_id=summary["run_id"], limit=20)
        self.assertEqual(len(points), 2)
        points_by_origin = {item["origin_id"]: item for item in points}
        normal_point = points_by_origin[-9001]
        important_point = points_by_origin[-9002]
        self.assertEqual(normal_point["occurred_at"], "2026-07-03T01:05:00+00:00")
        self.assertEqual(normal_point["telegram_deeplink"], "tg://resolve?domain=normal_source&post=11")
        self.assertNotEqual(normal_point["telegram_deeplink"], "tg://resolve?domain=forged&post=1")
        self.assertEqual(normal_point["message_id"], 11)
        self.assertEqual(normal_point["source_refs"], ["main/-9001/0/11"])
        self.assertEqual(normal_point["importance_score"], 4)
        self.assertEqual(normal_point["tags"], ["normal", "info", "derived"])
        self.assertFalse(normal_point["origin_important"])
        self.assertTrue(important_point["origin_important"])
        self.assertEqual(important_point["telegram_deeplink"], "tg://resolve?domain=important_source&post=22")

        records = self.store.list_daily_summary_records(run_id=summary["run_id"], limit=20)
        self.assertEqual(
            {item["record_type"] for item in records},
            {"important_origin", "important_daily", "point_daily"},
        )
        point_daily = next(item for item in records if item["record_type"] == "point_daily")
        self.assertEqual(point_daily["tags"], ["point"])
        self.assertIn("Fake daily_point_summary", point_daily["content_preview"])

        outbox = self.store.list_delivery_outbox(summary_run_id=summary["run_id"])
        self.assertEqual(len(outbox), 2)
        by_kind = {item["content_kind"]: item for item in outbox}
        self.assertEqual(set(by_kind), {"important_summary", "point_summary"})
        self.assertEqual(by_kind["important_summary"]["chunk_index"], 1)
        self.assertEqual(by_kind["important_summary"]["chunk_count"], 1)
        self.assertEqual(by_kind["point_summary"]["chunk_index"], 1)
        self.assertEqual(by_kind["point_summary"]["chunk_count"], 1)
        important_delivery = by_kind["important_summary"]["content"]
        point_delivery = by_kind["point_summary"]["content"]
        self.assertNotIn("- Tags: #point", important_delivery)
        self.assertIn("- Tags: #point", point_delivery)
        self.assertIn("Fake daily_point_summary", point_delivery)
        self.assertEqual(summary["progress"]["delivery_count"], 2)

    def test_point_extraction_batches_all_unmatched_messages(self) -> None:
        self._origin(-9101, "Unmatched Source", "misc")
        for index in range(205):
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=-9101,
                    message_id=index + 1,
                    sent_at=f"2026-07-03T01:{index % 60:02d}:00+00:00",
                    ingested_at=utc_now_iso(),
                    text=f"unmatched payload {index + 1}",
                ),
                event_type="new",
            )

        package = build_daily_package(
            self.store,
            self.config,
            run_date="2026-07-03",
            timezone_name="UTC",
            scope={"account_id": "main", "tag_groups": ["ai info"]},
        )
        package_payload = json.loads(Path(package["package_json_path"]).read_text(encoding="utf-8"))
        self.assertEqual([item["origin_id"] for item in package_payload["unmatched_origins"]], [-9101])
        self.assertEqual(package_payload["stats"]["origin_count"], 1)
        self.assertEqual(package_payload["stats"]["message_count"], 205)
        self.assertEqual(package_payload["stats"]["point_origin_count"], 1)
        self.assertEqual(package_payload["stats"]["point_message_count"], 205)

        fake_config, fake_log = self._structured_ai_config()
        summary = run_daily_summary(self.store, fake_config, package_run_id=package["run_id"])

        self.assertEqual(summary["status"], "completed")
        calls = [
            item
            for item in self._structured_provider_calls(fake_log)
            if item["task"] == "message_point_extraction"
        ]
        self.assertEqual(len(calls), 2)
        self.assertEqual([len(item["message_ids"]) for item in calls], [200, 5])
        all_message_ids = [message_id for item in calls for message_id in item["message_ids"]]
        self.assertEqual(sorted(all_message_ids), list(range(1, 206)))
        self.assertEqual(len(set(all_message_ids)), 205)
        self.assertEqual(summary["progress"]["point_extraction_count"], 2)
        all_calls = self._structured_provider_calls(fake_log)
        self.assertEqual(
            next(item for item in all_calls if item["task"] == "daily_point_summary")["persisted_point_count"],
            0,
        )
        points = self.store.list_daily_message_points(run_id=summary["run_id"], limit=20)
        self.assertEqual(
            {item["message_id"] for item in points},
            {int(item["message_ids"][0]) for item in calls},
        )

    def test_parent_topic_messages_are_canonicalized_once_for_points(self) -> None:
        self._origin(-9201, "Parent", "info")
        self.store.upsert_origin(
            OriginRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-9201,
                topic_id=42,
                parent_origin_id=-9201,
                origin_type="topic",
                title="Topic 42",
            )
        )
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-9201,
                topic_id=42,
                enabled=True,
                tags="topic,info",
            )
        )
        for message_id, topic_id, text in (
            (1, None, "parent-only message"),
            (42, 42, "topic message"),
        ):
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=-9201,
                    topic_id=topic_id,
                    message_id=message_id,
                    sent_at="2026-07-03T03:00:00+00:00",
                    ingested_at=utc_now_iso(),
                    text=text,
                ),
                event_type="new",
            )

        package = build_daily_package(
            self.store,
            self.config,
            run_date="2026-07-03",
            timezone_name="UTC",
            scope={"account_id": "main"},
        )
        payload = json.loads(Path(package["package_json_path"]).read_text(encoding="utf-8"))
        canonical_messages = {
            int(item["origin"]["topic_id"]): [message["message_id"] for message in item["messages"]]
            for item in payload["point_origins"]
        }
        self.assertEqual(canonical_messages, {0: [1], 42: [42]})

        fake_config, fake_log = self._structured_ai_config()
        summary = run_daily_summary(self.store, fake_config, package_run_id=package["run_id"])

        self.assertEqual(summary["status"], "completed")
        point_calls = [
            item
            for item in self._structured_provider_calls(fake_log)
            if item["task"] == "message_point_extraction"
        ]
        self.assertEqual(
            {(item["origin"]["topic_id"], tuple(item["message_ids"])) for item in point_calls},
            {(0, (1,)), (42, (42,))},
        )
        points = self.store.list_daily_message_points(run_id=summary["run_id"], limit=20)
        self.assertEqual({(item["topic_id"], item["message_id"]) for item in points}, {(0, 1), (42, 42)})

    def test_ai_command_placeholders_expand_model_schema_and_images(self) -> None:
        output_path = self.root / "point.json"
        schema_path = self.root / "point.schema.json"

        expanded = _expand_command(
            ["codex", "exec", "{model}", "{output_schema}", "{images}", "--task={task}", "{output}"],
            output_path,
            ["one.png", "two.png"],
            task_name="message_point_extraction",
            model="gpt-5.6-sol",
            output_schema_path=schema_path,
        )

        self.assertEqual(
            expanded,
            [
                "codex",
                "exec",
                "--ephemeral",
                "--sandbox",
                "read-only",
                "--disable",
                "hooks",
                "--model",
                "gpt-5.6-sol",
                "--output-schema",
                str(schema_path),
                "--image",
                "one.png",
                "--image",
                "two.png",
                "--task=message_point_extraction",
                str(output_path),
            ],
        )

        legacy = _expand_command(
            [
                "codex",
                "-a",
                "never",
                "exec",
                "--skip-git-repo-check",
                "--output-last-message",
                "{output}",
                "{images}",
                "-",
            ],
            output_path,
            [],
            task_name="message_point_extraction",
            model="gpt-5.6-sol",
            output_schema_path=schema_path,
        )
        exec_index = legacy.index("exec")
        self.assertEqual(
            legacy[exec_index + 1 : exec_index + 10],
            [
                "--ephemeral",
                "--sandbox",
                "read-only",
                "--disable",
                "hooks",
                "--model",
                "gpt-5.6-sol",
                "--output-schema",
                str(schema_path),
            ],
        )
        self.assertEqual(legacy.count("--ephemeral"), 1)
        self.assertEqual(legacy.count("--sandbox"), 1)
        self.assertEqual(legacy.count("--disable"), 1)
        self.assertEqual(legacy.count("--model"), 1)
        self.assertEqual(legacy.count("--output-schema"), 1)

        explicit_hooks = _expand_command(
            ["codex", "exec", "--enable", "hooks", "--ephemeral", "{output}"],
            output_path,
            [],
        )
        self.assertEqual(explicit_hooks.count("--ephemeral"), 1)
        self.assertNotIn("--disable", explicit_hooks)

        explicit_hooks_equals = _expand_command(
            ["codex", "--config=features.hooks=true", "exec", "{output}"],
            output_path,
            [],
        )
        self.assertNotIn("--disable", explicit_hooks_equals)

        explicit_sandbox = _expand_command(
            ["codex", "exec", "--sandbox", "workspace-write", "{output}"],
            output_path,
            [],
        )
        self.assertEqual(explicit_sandbox.count("--sandbox"), 1)
        self.assertIn("workspace-write", explicit_sandbox)

    def test_default_codex_command_uses_read_only_sandbox(self) -> None:
        command = DailyAiConfig().command

        sandbox_index = command.index("--sandbox")
        self.assertEqual(command[sandbox_index + 1], "read-only")
        self.assertEqual(_daily_ai_work_dir(self.config), self.root / "ai-work")

    def test_worker_interruption_terminates_running_provider_process(self) -> None:
        provider_path = self.root / "slow_interrupted_provider.py"
        provider_path.write_text(
            "import sys\n"
            "import time\n"
            "sys.stdin.read()\n"
            "time.sleep(30)\n",
            encoding="utf-8",
        )
        config = AppConfig(
            storage=self.config.storage,
            telegram=self.config.telegram,
            server=self.config.server,
            logging=self.config.logging,
            daily=DailyPackagingConfig(
                output_dir=self.config.daily.output_dir,
                ai=DailyAiConfig(
                    provider="fake",
                    command=[sys.executable, str(provider_path)],
                    timeout_seconds=60,
                ),
            ),
        )
        checks = 0
        processes = []

        def interrupt_after_process_start() -> None:
            nonlocal checks
            checks += 1
            if checks > 1:
                raise DailyJobInterrupted("worker stopping")

        def track_process(process: object | None, task_name: str) -> None:
            processes.append(process)

        with self.assertRaises(DailyJobInterrupted):
            _run_summary_provider(
                config,
                "prompt",
                self.root / "interrupted-output.md",
                [],
                cancel_check=interrupt_after_process_start,
                process_callback=track_process,
                provider_state=AiProviderRuntimeState(),
            )

        self.assertEqual(len(processes), 2)
        process = processes[0]
        self.assertIsNotNone(process)
        assert process is not None
        self.assertIsNotNone(process.poll())
        self.assertIsNone(processes[1])

    def test_cli_daily_package_and_summary_commands_run(self) -> None:
        self._origin(-3001, "CLI Daily", "cli,info")
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-3001,
                message_id=1,
                sent_at="2026-07-03T01:00:00+00:00",
                ingested_at=utc_now_iso(),
                text="cli daily payload",
            ),
            event_type="new",
        )
        config_path = self.root / "config.yml"
        config_path.write_text(
            f"""
storage:
  data_dir: "{self.root}"
  database: "{self.root / "archive.db"}"
telegram:
  accounts:
    - account_id: main
      api_id: 1
      api_hash: hash
      session_name: main
logging:
  file: ""
daily:
  output_dir: "{self.root / "daily-packages"}"
  systemd_user_dir: "{self.root / "systemd-user"}"
  ai:
    provider: disabled
""",
            encoding="utf-8",
        )

        stdout = io.StringIO()
        with redirect_stdout(stdout):
            code = main(["--config", str(config_path), "daily-package", "--date", "2026-07-03", "--timezone", "UTC", "--account-id", "main"])
        self.assertEqual(code, 0)
        package = json.loads(stdout.getvalue())
        self.assertEqual(package["status"], "completed")

        stdout = io.StringIO()
        with redirect_stdout(stdout):
            code = main(["--config", str(config_path), "daily-summary", "--package-run-id", package["run_id"]])
        self.assertEqual(code, 0)
        summary = json.loads(stdout.getvalue())
        self.assertEqual(summary["status"], "completed")

        stdout = io.StringIO()
        with redirect_stdout(stdout):
            code = main(["--config", str(config_path), "daily-run", "--date", "2026-07-03", "--timezone", "UTC", "--account-id", "main"])
        self.assertEqual(code, 0)
        run = json.loads(stdout.getvalue())
        self.assertEqual(run["status"], "completed")
        self.assertEqual(run["package"]["status"], "completed")
        self.assertEqual(run["summary"]["status"], "completed")

        stdout = io.StringIO()
        with redirect_stdout(stdout):
            code = main(
                [
                    "--config",
                    str(config_path),
                    "daily-run",
                    "--date",
                    "2026-07-04",
                    "--timezone",
                    "UTC",
                    "--account-id",
                    "main",
                    "--enqueue-only",
                ]
            )
        self.assertEqual(code, 0)
        queued = json.loads(stdout.getvalue())
        self.assertEqual(queued["status"], "queued")
        self.assertEqual(queued["mode"], "enqueue-only")
        self.assertIsNone(queued["package_run_id"])
        self.assertIsNone(queued["summary_run_id"])

    def test_daily_summary_job_can_cancel_running_provider_process(self) -> None:
        self._origin(-1001, "Cancelable Daily", "web3,info")
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-1001,
                message_id=1,
                sent_at="2026-07-03T01:00:00+00:00",
                ingested_at=utc_now_iso(),
                text="cancel me",
            ),
            event_type="new",
        )
        slow_provider = self.root / "slow_provider.py"
        slow_provider.write_text(
            "from pathlib import Path\n"
            "import sys\n"
            "import time\n"
            "sys.stdin.read()\n"
            "time.sleep(5)\n"
            "Path(sys.argv[1]).write_text('# done', encoding='utf-8')\n",
            encoding="utf-8",
        )
        slow_config = AppConfig(
            storage=self.config.storage,
            telegram=self.config.telegram,
            server=self.config.server,
            logging=self.config.logging,
            daily=DailyPackagingConfig(
                output_dir=self.config.daily.output_dir,
                systemd_user_dir=self.config.daily.systemd_user_dir,
                ai=DailyAiConfig(
                    provider="fake",
                    command=[sys.executable, str(slow_provider), "{output}", "{task}"],
                    timeout_seconds=10,
                ),
            ),
            config_path=self.config.config_path,
        )

        worker = DailyJobWorker(self.store, slow_config, poll_interval=0.05)
        worker.start()
        try:
            job = worker.enqueue(
                run_date="2026-07-03",
                timezone_name="UTC",
                scope={"account_id": "main"},
            )
            deadline = time.time() + 3
            current = job
            while time.time() < deadline:
                current = self.store.get_daily_summary_job(job["job_id"])
                assert current is not None
                if (current.get("progress") or {}).get("pid"):
                    break
                time.sleep(0.05)

            canceled = worker.cancel(job["job_id"])
            self.assertIn(canceled["status"], {"cancel_requested", "canceled"})
            deadline = time.time() + 3
            while time.time() < deadline:
                current = self.store.get_daily_summary_job(job["job_id"])
                assert current is not None
                if current["status"] == "canceled":
                    break
                time.sleep(0.05)
            self.assertEqual(current["status"], "canceled")
            self.assertEqual(current["progress_label"], "canceled")
        finally:
            worker.stop()

    def test_codex_usage_limit_activates_run_local_fallback_circuit(self) -> None:
        counter_path = self.root / "codex-attempts.txt"
        provider_path = self.root / "limited_codex.py"
        provider_path.write_text(
            "from pathlib import Path\n"
            "import sys\n"
            "sys.stdin.read()\n"
            "path = Path(sys.argv[1])\n"
            "path.write_text(path.read_text() + 'attempt\\n' if path.exists() else 'attempt\\n')\n"
            "print(\"ERROR: You've hit your usage limit. Visit https://chatgpt.com/codex/settings/usage to purchase more credits or try again at 11:33 PM.\", file=sys.stderr)\n"
            "raise SystemExit(1)\n",
            encoding="utf-8",
        )
        key_path = self.root / "fallback-key"
        key_path.write_text("local-secret", encoding="utf-8")
        config = AppConfig(
            storage=self.config.storage,
            telegram=self.config.telegram,
            server=self.config.server,
            logging=self.config.logging,
            daily=DailyPackagingConfig(
                output_dir=self.config.daily.output_dir,
                ai=DailyAiConfig(
                    provider="codex-cli",
                    command=[sys.executable, str(provider_path), str(counter_path)],
                    fallback=DailyAiFallbackConfig(
                        enabled=True,
                        base_url="https://fallback.example/v1",
                        api_key_file=key_path,
                    ),
                ),
            ),
        )
        state = AiProviderRuntimeState()

        def fake_fallback(
            _config: AppConfig,
            _prompt: str,
            output_path: Path,
            _images: list[str],
            **kwargs: object,
        ) -> AiProviderResult:
            runtime_state = kwargs["provider_state"]
            assert isinstance(runtime_state, AiProviderRuntimeState)
            runtime_state.register("openai-compatible:deepseek-v4-flash")
            output_path.write_text("fallback output", encoding="utf-8")
            return AiProviderResult(
                content="fallback output",
                provider="openai-compatible:deepseek-v4-flash",
            )

        with patch(
            "tele_mess_core.daily._run_openai_fallback_provider",
            side_effect=fake_fallback,
        ) as fallback:
            first = _run_summary_provider(
                config,
                "first task",
                self.root / "first.md",
                [],
                provider_state=state,
            )
            second = _run_summary_provider(
                config,
                "second task",
                self.root / "second.md",
                [],
                provider_state=state,
            )

        self.assertEqual(first.content, "fallback output")
        self.assertEqual(second.content, "fallback output")
        self.assertTrue(state.fallback_active)
        self.assertEqual(counter_path.read_text(encoding="utf-8").splitlines(), ["attempt"])
        self.assertEqual(fallback.call_count, 2)

    def test_codex_limit_preflight_activates_fallback_without_starting_codex(self) -> None:
        key_path = self.root / "fallback-key"
        key_path.write_text("local-secret", encoding="utf-8")
        config = AppConfig(
            storage=self.config.storage,
            telegram=self.config.telegram,
            server=self.config.server,
            logging=self.config.logging,
            daily=DailyPackagingConfig(
                output_dir=self.config.daily.output_dir,
                ai=DailyAiConfig(
                    provider="codex-cli",
                    command=["codex", "exec", "-"],
                    fallback=DailyAiFallbackConfig(
                        enabled=True,
                        base_url="https://fallback.example/v1",
                        api_key_file=key_path,
                    ),
                ),
            ),
        )
        state = AiProviderRuntimeState()

        def fake_fallback(
            _config: AppConfig,
            _prompt: str,
            output_path: Path,
            _images: list[str],
            **kwargs: object,
        ) -> AiProviderResult:
            runtime_state = kwargs["provider_state"]
            assert isinstance(runtime_state, AiProviderRuntimeState)
            runtime_state.register("openai-compatible:deepseek-v4-flash")
            output_path.write_text("fallback output", encoding="utf-8")
            return AiProviderResult(
                content="fallback output",
                provider="openai-compatible:deepseek-v4-flash",
            )

        with (
            patch(
                "tele_mess_core.daily._read_codex_limit_status",
                return_value=CodexRateLimitStatus(True, "codex:rate_limit_reached"),
            ) as probe,
            patch("tele_mess_core.daily._run_codex_provider") as codex,
            patch(
                "tele_mess_core.daily._run_openai_fallback_provider",
                side_effect=fake_fallback,
            ) as fallback,
        ):
            first = _run_summary_provider(
                config,
                "first task",
                self.root / "preflight-first.md",
                [],
                provider_state=state,
            )
            second = _run_summary_provider(
                config,
                "second task",
                self.root / "preflight-second.md",
                [],
                provider_state=state,
            )

        self.assertEqual(first.content, "fallback output")
        self.assertEqual(second.content, "fallback output")
        self.assertTrue(state.fallback_active)
        self.assertIn("rate_limit_reached", str(state.fallback_reason))
        probe.assert_called_once()
        codex.assert_not_called()
        self.assertEqual(fallback.call_count, 2)

    def test_generic_codex_failure_uses_fresh_limit_snapshot_as_confirmation(self) -> None:
        key_path = self.root / "fallback-key"
        key_path.write_text("local-secret", encoding="utf-8")
        config = AppConfig(
            storage=self.config.storage,
            telegram=self.config.telegram,
            server=self.config.server,
            logging=self.config.logging,
            daily=DailyPackagingConfig(
                output_dir=self.config.daily.output_dir,
                ai=DailyAiConfig(
                    provider="codex-cli",
                    command=["codex", "exec", "-"],
                    fallback=DailyAiFallbackConfig(
                        enabled=True,
                        base_url="https://fallback.example/v1",
                        api_key_file=key_path,
                    ),
                ),
            ),
        )
        state = AiProviderRuntimeState()
        generic_error = AiProviderError(
            "Codex CLI failed with exit code 1",
            kind="codex_failed",
            provider="codex-cli",
        )

        with (
            patch(
                "tele_mess_core.daily._read_codex_limit_status",
                side_effect=[
                    CodexRateLimitStatus(False),
                    CodexRateLimitStatus(True, "codex:secondary_window_reached"),
                ],
            ) as probe,
            patch("tele_mess_core.daily._run_codex_provider", side_effect=generic_error),
            patch(
                "tele_mess_core.daily._run_openai_fallback_provider",
                return_value=AiProviderResult(
                    content="confirmed fallback",
                    provider="openai-compatible:deepseek-v4-flash",
                ),
            ) as fallback,
        ):
            result = _run_summary_provider(
                config,
                "task",
                self.root / "confirmed.md",
                [],
                provider_state=state,
            )

        self.assertEqual(result.content, "confirmed fallback")
        self.assertTrue(state.fallback_active)
        self.assertIn("secondary_window_reached", str(state.fallback_reason))
        self.assertEqual(probe.call_count, 2)
        fallback.assert_called_once()

    def test_codex_errors_are_classified_without_persisting_prompt_or_key(self) -> None:
        usage = _codex_provider_error(
            "private Telegram body\nERROR: You've hit your usage limit and try again at 11:33 PM.",
            returncode=1,
        )
        self.assertEqual(usage.kind, "codex_usage_limit")
        self.assertTrue(usage.retryable)
        self.assertNotIn("Telegram", str(usage))

        for detail in (
            "You've hit your usage limit for GPT-5.6 Sol. Switch to another model now.",
            "You've hit your usage limit.",
            "You’ve hit your usage limit.",
            '{"code":"usage_limit_exceeded"}',
            '{"rateLimitReachedType":"workspace_owner_credits_depleted"}',
        ):
            with self.subTest(detail=detail):
                variant = _codex_provider_error(detail, returncode=1)
                self.assertEqual(variant.kind, "codex_usage_limit")
                self.assertTrue(variant.retryable)

        generic = _codex_provider_error(
            "prompt /home/user/private/image.png sk-private\nERROR: arbitrary upstream failure",
            returncode=7,
        )
        self.assertEqual(generic.kind, "codex_failed")
        self.assertNotIn("/home", str(generic))
        self.assertNotIn("sk-private", str(generic))

    def test_provider_timeout_closes_all_process_pipes(self) -> None:
        key_path = self.root / "fallback-key"
        key_path.write_text("local-secret", encoding="utf-8")
        config = AppConfig(
            storage=self.config.storage,
            telegram=self.config.telegram,
            server=self.config.server,
            logging=self.config.logging,
            daily=DailyPackagingConfig(
                output_dir=self.config.daily.output_dir,
                ai=DailyAiConfig(
                    provider="codex-cli",
                    command=["codex", "exec", "-"],
                    timeout_seconds=1,
                    fallback=DailyAiFallbackConfig(
                        enabled=True,
                        base_url="https://fallback.example/v1",
                        api_key_file=key_path,
                    ),
                ),
            ),
        )

        class _FakePipe:
            def __init__(self) -> None:
                self.closed = False

            def close(self) -> None:
                self.closed = True

        class _TimeoutProcess:
            def __init__(self, *_args: object, **_kwargs: object) -> None:
                self.pid = 424242
                self.stdin = _FakePipe()
                self.stdout = _FakePipe()
                self.stderr = _FakePipe()
                self.returncode = None

            def poll(self) -> int | None:
                return 0

            def communicate(self, input: str | None = None, timeout: float | None = None) -> tuple[str, str]:
                raise subprocess.TimeoutExpired(cmd="fake", timeout=timeout or 0.1)

        for label, runner, expected_kind in (
            ("codex", _run_codex_provider, "codex_timeout"),
            ("fallback", _run_openai_fallback_provider, "fallback_timeout"),
        ):
            with self.subTest(provider=label):
                fake_proc = _TimeoutProcess()
                monotonic_values = iter([0.0, 0.0, 100.0])
                with (
                    patch("tele_mess_core.daily_providers.subprocess.Popen", return_value=fake_proc),
                    patch(
                        "tele_mess_core.daily_providers.time_module.monotonic",
                        side_effect=lambda vals=monotonic_values: next(vals, 100.0),
                    ),
                ):
                    with self.assertRaises(AiProviderError) as ctx:
                        runner(
                            config,
                            "timeout test prompt",
                            self.root / f"{label}-timeout.md",
                            [],
                            task_name="summary",
                            output_schema_path=None,
                            cancel_check=None,
                            process_callback=None,
                            provider_state=AiProviderRuntimeState(),
                        )
                self.assertEqual(ctx.exception.kind, expected_kind)
                self.assertTrue(fake_proc.stdin.closed)
                self.assertTrue(fake_proc.stdout.closed)
                self.assertTrue(fake_proc.stderr.closed)


if __name__ == "__main__":
    unittest.main()
