from __future__ import annotations

import json
import sys
import tempfile
import unittest
import uuid
from pathlib import Path

from tele_mess_core.archive import ArchiveStore
from tele_mess_core.config import (
    AppConfig,
    DailyAiConfig,
    DailyDeliveryConfig,
    DailyPackagingConfig,
    LoggingConfig,
    ServerConfig,
    StorageConfig,
    TelegramAccountConfig,
    TelegramConfig,
)
from tele_mess_core.models import (
    AccountAuthRecord,
    AccountRecord,
    BackupPolicyRecord,
    MessageRecord,
    OriginRecord,
    SOURCE_TELEGRAM,
    utc_now_iso,
)


class DailyTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.store = ArchiveStore(self.root / "archive.db")
        self.store.initialize()
        self.store.upsert_account(
            AccountRecord(source=SOURCE_TELEGRAM, account_id="main", display_name="Main", kind="telegram")
        )
        self.config = AppConfig(
            storage=StorageConfig(data_dir=self.root, database=self.root / "archive.db"),
            telegram=TelegramConfig(),
            server=ServerConfig(),
            logging=LoggingConfig(file=None),
            daily=DailyPackagingConfig(
                output_dir=self.root / "daily-packages",
                systemd_user_dir=self.root / "systemd-user",
                ai=DailyAiConfig(provider="disabled"),
            ),
            config_path=self.root / "config.yml",
        )

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def _structured_ai_config(self, *, delivery: bool = False) -> tuple[AppConfig, Path]:
        provider_path = self.root / "structured_provider.py"
        log_path = self.root / f"structured_provider_{uuid.uuid4().hex}.jsonl"
        provider_path.write_text(
            "from pathlib import Path\n"
            "import json\n"
            "import sqlite3\n"
            "import sys\n"
            "prompt = sys.stdin.read()\n"
            "output = Path(sys.argv[1])\n"
            "task = sys.argv[2]\n"
            "log_path = Path(sys.argv[3])\n"
            "extra = sys.argv[4:]\n"
            "origin = {}\n"
            "evidence = []\n"
            "persisted_point_count = None\n"
            "if task == 'message_point_extraction':\n"
            "    origin_text, evidence_text = prompt.split('Origin metadata:\\n', 1)[1].split('\\n\\nMessage evidence:\\n', 1)\n"
            "    origin = json.loads(origin_text)\n"
            "    evidence = json.loads(evidence_text)\n"
            "    first = evidence[0]\n"
            "    last = evidence[-1]\n"
            "    payload = {'points': [{'source_message_ids': [first['message_id']], 'tags': ['derived'], "
            "'content': f\"Point for {origin.get('origin_id')}/{origin.get('topic_id', 0)} messages {first['message_id']}-{last['message_id']}\", "
            "'importance_score': 4, 'importance_reason': 'fake material update', "
            "'occurred_at': '1900-01-01T00:00:00+00:00', "
            "'telegram_deeplink': 'tg://resolve?domain=forged&post=1'}]}\n"
            "    output.write_text(json.dumps(payload, ensure_ascii=False), encoding='utf-8')\n"
            "else:\n"
            "    if task == 'daily_point_summary':\n"
            "        with sqlite3.connect(log_path.parent / 'archive.db') as connection:\n"
            "            persisted_point_count = connection.execute('SELECT COUNT(*) FROM daily_message_points').fetchone()[0]\n"
            "    output.write_text(f'# Fake {task}\\n\\nGenerated from validated inputs.\\n', encoding='utf-8')\n"
            "with log_path.open('a', encoding='utf-8') as handle:\n"
            "    handle.write(json.dumps({'task': task, 'args': extra, 'origin': origin, "
            "'message_ids': [item.get('message_id') for item in evidence], "
            "'persisted_point_count': persisted_point_count}, ensure_ascii=False) + '\\n')\n",
            encoding="utf-8",
        )
        return (
            AppConfig(
                storage=self.config.storage,
                telegram=self.config.telegram,
                server=self.config.server,
                logging=self.config.logging,
                daily=DailyPackagingConfig(
                    output_dir=self.config.daily.output_dir,
                    systemd_user_dir=self.config.daily.systemd_user_dir,
                    ai=DailyAiConfig(
                        provider="fake-structured",
                        model="gpt-5.6-sol",
                        command=[
                            sys.executable,
                            str(provider_path),
                            "{output}",
                            "{task}",
                            str(log_path),
                            "{output_schema}",
                            "{images}",
                        ],
                    ),
                    delivery=DailyDeliveryConfig(
                        enabled=delivery,
                        account_id="main" if delivery else "",
                        origin_id=-9900 if delivery else None,
                    ),
                ),
                config_path=self.config.config_path,
            ),
            log_path,
        )

    def _structured_provider_calls(self, log_path: Path) -> list[dict[str, object]]:
        return [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines()]

    def _configure_main_account(self) -> None:
        self.config.telegram.accounts.append(
            TelegramAccountConfig(
                account_id="main",
                api_id=1,
                api_hash="test",
                session_name="main",
                session_dir=self.root / "sessions",
            )
        )

    def _origin(self, origin_id: int, title: str, tags: str, important: bool = False) -> None:
        self.store.upsert_origin(
            OriginRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=origin_id,
                origin_type="group",
                title=title,
                important=important,
            )
        )
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=origin_id,
                enabled=True,
                tags=tags,
            )
        )


class DailyJobWorkerBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.store = ArchiveStore(self.root / "archive.db")
        self.store.initialize()
        self.store.upsert_account(
            AccountRecord(source=SOURCE_TELEGRAM, account_id="main", display_name="Main", kind="telegram")
        )
        self.config = AppConfig(
            storage=StorageConfig(data_dir=self.root, database=self.root / "archive.db"),
            telegram=TelegramConfig(
                accounts=[
                    TelegramAccountConfig(
                        account_id="main",
                        api_id=1,
                        api_hash="test",
                        session_name="main",
                        session_dir=self.root / "sessions",
                    )
                ]
            ),
            server=ServerConfig(token="secret"),
            logging=LoggingConfig(file=None),
            daily=DailyPackagingConfig(
                output_dir=self.root / "daily-packages",
                ai=DailyAiConfig(provider="disabled"),
            ),
        )
        self.store.upsert_origin(
            OriginRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                origin_type="group",
                title="Daily Source",
            )
        )
        self.store.set_backup_policy(
            BackupPolicyRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-1001,
                enabled=True,
                tags="info",
            )
        )
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-1001,
                message_id=1,
                sent_at="2026-07-03T12:00:00+00:00",
                ingested_at=utc_now_iso(),
                text="durable worker payload",
            ),
            event_type="new",
        )

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()
