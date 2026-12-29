from __future__ import annotations

import shlex
import tempfile
import unittest
from pathlib import Path

from unittest.mock import patch

from tele_mess_core.config import load_config
from tele_mess_core.maintenance import install_raw_json_cleanup_timer, remove_raw_json_cleanup_timer


class MaintenanceTest(unittest.TestCase):
    def test_raw_json_cleanup_schedule_writes_systemd_user_timer_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config_path = root / "config.yml"
            config_path.write_text(
                f"""
storage:
  database: "{root / "archive.db"}"
  raw_json_retention_days: 7
telegram:
  api_id: 1
  api_hash: hash
daily:
  systemd_user_dir: "{root / "systemd-user"}"
  cli_path: ./bin/tele-mess-core
""",
                encoding="utf-8",
            )
            workspace = root / "Mac Workspace"
            config = load_config(config_path, workspace_dir=workspace)

            result = install_raw_json_cleanup_timer(
                config,
                retention_days=7,
                on_calendar="weekly",
                vacuum=True,
                activate=False,
            )

            self.assertTrue(result["installed"])
            service = root / "systemd-user" / "tele-mess-core-raw-json-cleanup.service"
            timer = root / "systemd-user" / "tele-mess-core-raw-json-cleanup.timer"
            service_text = service.read_text(encoding="utf-8")
            self.assertIn("cleanup-raw-json --retention-days 7 --vacuum", service_text)
            exec_start = next(
                line.removeprefix("ExecStart=")
                for line in service_text.splitlines()
                if line.startswith("ExecStart=")
            )
            command = shlex.split(exec_start)
            self.assertEqual(command[command.index("--workspace") + 1], str(workspace.resolve()))
            self.assertEqual(command[command.index("--config") + 1], str(config_path.resolve()))
            self.assertIn("OnCalendar=weekly", timer.read_text(encoding="utf-8"))

    def test_systemctl_calls_pass_bounded_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config_path = root / "config.yml"
            config_path.write_text(
                f"""
storage:
  database: "{root / "archive.db"}"
  raw_json_retention_days: 7
telegram:
  api_id: 1
  api_hash: hash
daily:
  systemd_user_dir: "{root / "systemd-user"}"
  cli_path: ./bin/tele-mess-core
""",
                encoding="utf-8",
            )
            config = load_config(config_path, workspace_dir=root / "ws")

            with patch("tele_mess_core.maintenance_systemd.subprocess.run") as mock_run:
                installed = install_raw_json_cleanup_timer(config, activate=True)
                removed = remove_raw_json_cleanup_timer(config, activate=True)

            self.assertTrue(installed["installed"])
            self.assertTrue(removed["removed"])
            self.assertEqual(mock_run.call_count, 4)
            for call in mock_run.call_args_list:
                self.assertEqual(call.args[0][:2], ["systemctl", "--user"])
                self.assertEqual(call.kwargs.get("timeout"), 30)


if __name__ == "__main__":
    unittest.main()
