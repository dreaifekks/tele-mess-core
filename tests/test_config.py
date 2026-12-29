from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from tele_mess_core.config import load_config


class ConfigTest(unittest.TestCase):
    def test_workspace_override_anchors_defaults_and_ai_work_dir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config_dir = root / "config-source"
            workspace = root / "Mac Workspace"
            config_dir.mkdir()
            config_path = config_dir / "config.yml"
            config_path.write_text(
                """
storage:
  data_dir: ./state
  database: ./state/archive.db
telegram:
  api_id: 1
  api_hash: hash
  session_dir: ./state/sessions
daily:
  ai:
    work_dir: ./ai-work
""",
                encoding="utf-8",
            )

            config = load_config(config_path, workspace_dir=workspace)
            resolved_workspace = workspace.resolve()

        self.assertEqual(config.workspace_dir, resolved_workspace)
        self.assertEqual(config.storage.data_dir, resolved_workspace / "state")
        self.assertEqual(config.storage.database, resolved_workspace / "state" / "archive.db")
        self.assertEqual(config.telegram.accounts[0].session_dir, resolved_workspace / "state" / "sessions")
        self.assertEqual(config.daily.ai.work_dir, resolved_workspace / "ai-work")

    def test_custom_data_dir_does_not_change_legacy_database_or_session_defaults(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config_path = root / "config.yml"
            config_path.write_text(
                """
storage:
  data_dir: ./custom-data
telegram:
  api_id: 1
  api_hash: hash
""",
                encoding="utf-8",
            )

            config = load_config(config_path)
            resolved_root = root.resolve()

        self.assertEqual(config.storage.data_dir, resolved_root / "custom-data")
        self.assertEqual(config.storage.database, resolved_root / "data" / "archive.db")
        self.assertEqual(config.telegram.accounts[0].session_dir, resolved_root / "data" / "sessions")

    def test_telegram_chats_are_ignored(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp) / "config.yml"
            config_path.write_text(
                """
storage:
  database: ./archive.db
  raw_json_retention_days: 10
telegram:
  accounts:
    - account_id: main
      api_id: 1
      api_hash: hash
      session_name: main
      chats:
        - id: -1001
          name: Legacy Chat
server:
  token: secret
""",
                encoding="utf-8",
            )

            config = load_config(config_path)

        account = config.telegram.accounts[0]
        self.assertEqual(config.storage.raw_json_retention_days, 10)
        self.assertEqual(account.account_id, "main")
        self.assertFalse(hasattr(account, "chats"))
        self.assertFalse(config.server.allow_unauthenticated_localhost)
        self.assertEqual(config.server.mcp_token, "")

    def test_mcp_token_is_parsed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp) / "config.yml"
            config_path.write_text(
                """
telegram:
  api_id: 1
  api_hash: hash
server:
  token: secret
  mcp_token: agent-secret
""",
                encoding="utf-8",
            )

            config = load_config(config_path)

        self.assertEqual(config.server.token, "secret")
        self.assertEqual(config.server.mcp_token, "agent-secret")

    def test_local_unauthenticated_server_opt_in_is_parsed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp) / "config.yml"
            config_path.write_text(
                """
telegram:
  api_id: 1
  api_hash: hash
server:
  host: 127.0.0.1
  token: ""
  allow_unauthenticated_localhost: true
""",
                encoding="utf-8",
            )

            config = load_config(config_path)

        self.assertTrue(config.server.allow_unauthenticated_localhost)

    def test_daily_packaging_config_is_parsed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp) / "config.yml"
            config_path.write_text(
                """
storage:
  database: ./archive.db
telegram:
  api_id: 1
  api_hash: hash
daily:
  output_dir: ./daily-output
  systemd_user_dir: ./systemd-user
  cli_path: ./bin/tele-mess-core
  ai:
    provider: disabled
    model: gpt-5.6-terra
    command: [python3, -c, pass]
    timeout_seconds: 12
  delivery:
    enabled: true
    account_id: main
    origin_id: -1001
    topic_id: 42
""",
                encoding="utf-8",
            )

            config = load_config(config_path)
            resolved_tmp = Path(tmp).resolve()

        self.assertEqual(config.daily.output_dir, resolved_tmp / "daily-output")
        self.assertEqual(config.daily.systemd_user_dir, resolved_tmp / "systemd-user")
        self.assertEqual(config.daily.cli_path, "./bin/tele-mess-core")
        self.assertEqual(config.daily.ai.provider, "disabled")
        self.assertEqual(config.daily.ai.model, "gpt-5.6-terra")
        self.assertEqual(config.daily.ai.timeout_seconds, 12)
        self.assertTrue(config.daily.delivery.enabled)
        self.assertEqual(config.daily.delivery.account_id, "main")
        self.assertEqual(config.daily.delivery.origin_id, -1001)
        self.assertEqual(config.daily.delivery.topic_id, 42)

    def test_daily_ai_defaults_to_gpt_5_6_sol_with_structured_output_placeholders(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp) / "config.yml"
            config_path.write_text(
                """
storage:
  database: ./archive.db
telegram:
  api_id: 1
  api_hash: hash
""",
                encoding="utf-8",
            )

            config = load_config(config_path)

        self.assertEqual(config.daily.ai.provider, "codex-cli")
        self.assertEqual(config.daily.ai.model, "gpt-5.6-sol")
        self.assertIn("--ephemeral", config.daily.ai.command)
        self.assertIn("--disable", config.daily.ai.command)
        self.assertIn("hooks", config.daily.ai.command)
        self.assertIn("{model}", config.daily.ai.command)
        self.assertIn("{output_schema}", config.daily.ai.command)
        self.assertFalse(config.daily.ai.fallback.enabled)
        self.assertEqual(config.daily.ai.fallback.provider, "openai-compatible")
        self.assertEqual(config.daily.ai.fallback.trigger, "usage-limit")
        self.assertIsNone(config.daily.ai.fallback.api_key_file)
        self.assertEqual(config.daily.ai.fallback.retry_delay_seconds, 1200)
        self.assertEqual(config.daily.ai.fallback.max_retries, 1)

    def test_daily_ai_fallback_is_parsed_with_relative_api_key_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            key_path = Path(tmp) / ".secrets" / "fallback-api-key"
            key_path.parent.mkdir(parents=True)
            key_path.write_text("test-token-placeholder\n", encoding="utf-8")
            config_path = Path(tmp) / "config.yml"
            config_path.write_text(
                """
storage:
  database: ./archive.db
telegram:
  api_id: 1
  api_hash: hash
daily:
  ai:
    fallback:
      enabled: true
      provider: openai-compatible
      trigger: usage-limit
      base_url: https://gateway.example/v1/
      model: deepseek-v4-flash
      api_key_file: ./.secrets/fallback-api-key
      retry_delay_seconds: 1200
      max_retries: 1
      supports_images: true
      supports_json_schema: true
""",
                encoding="utf-8",
            )

            config = load_config(config_path)
            resolved_key_path = key_path.resolve()

        fallback = config.daily.ai.fallback
        self.assertTrue(fallback.enabled)
        self.assertEqual(fallback.provider, "openai-compatible")
        self.assertEqual(fallback.trigger, "usage-limit")
        self.assertEqual(fallback.base_url, "https://gateway.example/v1")
        self.assertEqual(fallback.model, "deepseek-v4-flash")
        self.assertEqual(fallback.api_key_file, resolved_key_path)
        self.assertEqual(fallback.retry_delay_seconds, 1200)
        self.assertEqual(fallback.max_retries, 1)
        self.assertTrue(fallback.supports_images)
        self.assertTrue(fallback.supports_json_schema)

    def test_daily_ai_fallback_rejects_invalid_settings(self) -> None:
        cases = (
            (
                "provider",
                "not-openai-compatible",
                "usage-limit",
                "https://gateway.example/v1",
                1200,
                1,
                "daily.ai.fallback.provider",
            ),
            (
                "trigger",
                "openai-compatible",
                "any-error",
                "https://gateway.example/v1",
                1200,
                1,
                "daily.ai.fallback.trigger",
            ),
            (
                "url",
                "openai-compatible",
                "usage-limit",
                "http://gateway.example/v1",
                1200,
                1,
                "daily.ai.fallback.base_url",
            ),
            (
                "retry delay",
                "openai-compatible",
                "usage-limit",
                "https://gateway.example/v1",
                -1,
                1,
                "daily.ai.fallback.retry_delay_seconds",
            ),
            (
                "retry count",
                "openai-compatible",
                "usage-limit",
                "https://gateway.example/v1",
                1200,
                2,
                "daily.ai.fallback.max_retries",
            ),
        )
        for name, provider, trigger, base_url, retry_delay, max_retries, error in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                key_path = Path(tmp) / ".secrets" / "fallback-api-key"
                key_path.parent.mkdir(parents=True)
                key_path.write_text("test-token-placeholder\n", encoding="utf-8")
                config_path = Path(tmp) / "config.yml"
                config_path.write_text(
                    f"""
storage:
  database: ./archive.db
telegram:
  api_id: 1
  api_hash: hash
daily:
  ai:
    fallback:
      enabled: true
      provider: {provider}
      trigger: {trigger}
      base_url: {base_url}
      model: deepseek-v4-flash
      api_key_file: ./.secrets/fallback-api-key
      retry_delay_seconds: {retry_delay}
      max_retries: {max_retries}
""",
                    encoding="utf-8",
                )

                with self.assertRaisesRegex(ValueError, error):
                    load_config(config_path)

    def test_daily_delivery_requires_target_when_enabled(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp) / "config.yml"
            config_path.write_text(
                """
storage:
  database: ./archive.db
telegram:
  api_id: 1
  api_hash: hash
daily:
  delivery:
    enabled: true
    account_id: main
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "daily.delivery.origin_id"):
                load_config(config_path)

    def test_media_download_config_defaults_and_overrides(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            default_path = Path(tmp) / "default.yml"
            default_path.write_text(
                """
storage:
  database: ./archive.db
telegram:
  api_id: 1
  api_hash: hash
""",
                encoding="utf-8",
            )
            default_cfg = load_config(default_path)
            self.assertEqual(default_cfg.telegram.media_download.effective_max_attempts(), 8)
            self.assertEqual(default_cfg.telegram.media_download.max_retry_delay_seconds, 3600.0)
            self.assertEqual(default_cfg.telegram.media_download.stale_seconds, 300.0)

            legacy_path = Path(tmp) / "legacy.yml"
            legacy_path.write_text(
                """
storage:
  database: ./archive.db
telegram:
  api_id: 1
  api_hash: hash
  media_download:
    retries: 2
    retry_delay_seconds: 0.5
""",
                encoding="utf-8",
            )
            legacy_cfg = load_config(legacy_path)
            self.assertEqual(legacy_cfg.telegram.media_download.effective_max_attempts(), 3)
            self.assertEqual(legacy_cfg.telegram.media_download.retry_delay_seconds, 0.5)

            explicit_path = Path(tmp) / "explicit.yml"
            explicit_path.write_text(
                """
storage:
  database: ./archive.db
telegram:
  api_id: 1
  api_hash: hash
  media_download:
    retries: 2
    max_attempts: 10
    max_retry_delay_seconds: 120
    stale_seconds: 90
""",
                encoding="utf-8",
            )
            explicit_cfg = load_config(explicit_path)
            self.assertEqual(explicit_cfg.telegram.media_download.effective_max_attempts(), 10)
            self.assertEqual(explicit_cfg.telegram.media_download.max_retry_delay_seconds, 120.0)
            self.assertEqual(explicit_cfg.telegram.media_download.stale_seconds, 90.0)


if __name__ == "__main__":
    unittest.main()
