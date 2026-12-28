from __future__ import annotations

import json
import shlex
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from _daily_test_fixtures import DailyTestBase
from tele_mess_core.config import TelegramAccountConfig, resolve_account_config
from tele_mess_core.daily import (
    _collect_image_paths,
    _origin_image_paths,
    build_daily_package,
    resolve_daily_summary_delivery,
    run_daily_summary,
    update_daily_package_schedule,
    update_daily_summary_delivery,
)
from tele_mess_core.models import (
    AccountAuthRecord,
    AccountRecord,
    BackupPolicyRecord,
    DailySummaryDeliveryRecord,
    MediaFileRecord,
    MessageRecord,
    OriginRecord,
    SOURCE_TELEGRAM,
    utc_now_iso,
)


class DailyPackagingTest(DailyTestBase):
    def test_tag_groups_assign_specific_groups_first_and_exclude_important_origins(self) -> None:
        self._origin(-1001, "Web3 Broad", "web3,info")
        self._origin(-1002, "Web3 Infra", "web3,it,info")
        self._origin(-1003, "AI Broad", "ai,info")
        self._origin(-1004, "Important AI", "ai,info", important=True)
        for chat_id, text in (
            (-1001, "web3 broad payload"),
            (-1002, "web3 infra payload"),
            (-1003, "ai broad payload"),
            (-1004, "important ai payload"),
        ):
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=chat_id,
                    message_id=1,
                    sent_at="2026-07-02T15:30:00+00:00",
                    ingested_at=utc_now_iso(),
                    text=text,
                ),
                event_type="new",
            )
        media_path = self.root / "important.png"
        media_path.write_bytes(b"fake-png")
        self.store.upsert_media_file(
            MediaFileRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-1004,
                message_id=1,
                file_path=str(media_path),
                media_kind="photo",
                mime_type="image/png",
                file_size=8,
            )
        )
        pdf_path = self.root / "important.pdf"
        pdf_path.write_bytes(b"fake-pdf")
        self.store.upsert_media_file(
            MediaFileRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-1004,
                message_id=1,
                file_index=1,
                file_path=str(pdf_path),
                media_kind="document",
                mime_type="application/pdf",
                file_size=8,
            )
        )

        package = build_daily_package(
            self.store,
            self.config,
            run_date="2026-07-03",
            timezone_name="Asia/Tokyo",
            scope={"account_id": "main", "tag_groups": ["web3 info", "web3 it info", "ai info"]},
        )

        self.assertEqual(package["status"], "completed")
        self.assertEqual(package["progress_current"], package["progress_total"])
        self.assertEqual(package["progress_label"], "completed")
        self.assertEqual(package["progress"]["normal_group_count"], 3)
        self.assertEqual(package["progress"]["important_origin_count"], 1)
        self.assertFalse((Path(package["output_dir"]) / "normal-groups").exists())
        payload = json.loads(Path(package["package_json_path"]).read_text(encoding="utf-8"))
        groups = {group["name"]: group for group in payload["normal_groups"]}
        self.assertEqual([origin["origin"]["origin_id"] for origin in groups["web3 it info"]["origins"]], [-1002])
        self.assertEqual([origin["origin"]["origin_id"] for origin in groups["web3 info"]["origins"]], [-1001])
        self.assertEqual([origin["origin"]["origin_id"] for origin in groups["ai info"]["origins"]], [-1003])
        self.assertEqual([origin["origin"]["origin_id"] for origin in payload["important_origins"]], [-1004])
        self.assertEqual(payload["stats"]["message_count"], 4)
        self.assertEqual(payload["stats"]["media_count"], 2)

        summary = run_daily_summary(self.store, self.config, package_run_id=package["run_id"])
        self.assertEqual(summary["status"], "completed")
        self.assertEqual(summary["progress_current"], summary["progress_total"])
        self.assertEqual(summary["progress_label"], "completed")
        self.assertEqual(summary["progress"]["normal_group_count"], 3)
        self.assertEqual(summary["progress"]["important_origin_count"], 1)
        self.assertIn("AI provider is disabled", Path(summary["summary_path"]).read_text(encoding="utf-8"))
        records = self.store.list_daily_summary_records(
            package_run_id=package["run_id"],
            tags=["ai", "info"],
            important=True,
        )
        self.assertEqual({item["record_type"] for item in records}, {"important_origin", "important_daily"})
        self.assertTrue(all(item["run_id"] == summary["run_id"] for item in records))
        self.assertTrue(all("AI provider is disabled" in item["content_preview"] for item in records))
        all_records = self.store.list_daily_summary_records(package_run_id=package["run_id"])
        self.assertEqual(
            {item["record_type"] for item in all_records},
            {"important_origin", "important_daily", "point_daily"},
        )
        point_daily = next(item for item in all_records if item["record_type"] == "point_daily")
        self.assertEqual(point_daily["tags"], ["point"])
        self.assertEqual(point_daily["tags_csv"], "point")
        self.assertEqual(self.store.list_daily_message_points(run_id=summary["run_id"]), [])

    def test_default_daily_package_groups_by_origin_tag_sets(self) -> None:
        self._origin(-5001, "Web3 One", "web3,info")
        self._origin(-5002, "Web3 Two", "web3,info")
        self._origin(-5003, "AI", "ai,info")
        for chat_id, text in (
            (-5001, "web3 one"),
            (-5002, "web3 two"),
            (-5003, "ai one"),
        ):
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=chat_id,
                    message_id=1,
                    sent_at="2026-07-03T01:00:00+00:00",
                    ingested_at=utc_now_iso(),
                    text=text,
                ),
                event_type="new",
            )

        package = build_daily_package(self.store, self.config, run_date="2026-07-03", timezone_name="UTC", scope={"account_id": "main"})
        payload = json.loads(Path(package["package_json_path"]).read_text(encoding="utf-8"))
        groups = {group["name"]: group for group in payload["normal_groups"]}
        self.assertTrue(payload["auto_tag_groups"])
        self.assertEqual(set(groups), {"web3,info", "ai,info"})
        self.assertEqual(groups["web3,info"]["origin_count"], 2)
        self.assertEqual(groups["ai,info"]["origin_count"], 1)

        summary = run_daily_summary(self.store, self.config, package_run_id=package["run_id"])
        records = self.store.list_daily_summary_records(package_run_id=package["run_id"])
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["record_type"], "point_daily")
        self.assertEqual(records[0]["tags"], ["point"])
        self.assertEqual(records[0]["tags_csv"], "point")
        point_prompts = list((Path(summary["output_dir"]) / "stages" / "message-points").glob("*.prompt.md"))
        self.assertEqual(len(point_prompts), 3)
        prompt_text = "\n".join(path.read_text(encoding="utf-8") for path in point_prompts)
        self.assertIn("TASK: message_point_extraction", prompt_text)
        self.assertIn('"tags": [\n    "web3",\n    "info"', prompt_text)
        self.assertFalse((Path(summary["output_dir"]) / "stages" / "normal-groups").exists())

    def test_daily_summary_delivers_final_summary_when_configured(self) -> None:
        self._configure_main_account()
        self._origin(-7001, "Delivery Source", "info")
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-7001,
                message_id=1,
                sent_at="2026-07-03T01:00:00+00:00",
                ingested_at=utc_now_iso(),
                text="delivery source",
            ),
            event_type="new",
        )
        package = build_daily_package(self.store, self.config, run_date="2026-07-03", timezone_name="UTC", scope={"account_id": "main"})
        self.store.set_daily_summary_delivery(
            DailySummaryDeliveryRecord(
                enabled=True,
                account_id="main",
                origin_id=-9001,
                topic_id=88,
            )
        )

        summary = run_daily_summary(self.store, self.config, package_run_id=package["run_id"])

        outbox = self.store.list_delivery_outbox(summary_run_id=summary["run_id"])
        self.assertEqual(len(outbox), 1)
        self.assertEqual(outbox[0]["content_kind"], "point_summary")
        self.assertEqual(outbox[0]["origin_id"], -9001)
        self.assertEqual(outbox[0]["topic_id"], 88)
        delivered_content = outbox[0]["content"]
        self.assertIn("**Daily Message Point Summary**", delivered_content)
        self.assertIn("- Date: `2026-07-03`", delivered_content)
        self.assertIn("- Timezone: `UTC`", delivered_content)
        self.assertIn("- Tags: #point", delivered_content)
        self.assertIn("- Summary provider: `disabled`", delivered_content)
        self.assertIn("No message points were extracted", delivered_content)

        self.assertEqual(summary["status"], "completed")
        self.assertEqual(summary["progress_current"], summary["progress_total"])
        self.assertEqual(summary["progress"]["delivery_count"], 1)
        summary_payload = json.loads((Path(summary["output_dir"]) / "summary.json").read_text(encoding="utf-8"))
        self.assertEqual(summary_payload["delivery"]["status"], "queued")
        self.assertEqual(summary_payload["delivery"]["delivery_kinds"], ["point_summary"])

    def test_image_paths_follow_the_archive_media_classification(self) -> None:
        media_dir = self.root / "media"
        media_dir.mkdir()
        photo = media_dir / "photo"
        sent_as_file = media_dir / "chart.png"
        clip = media_dir / "clip.mp4"
        for path in (photo, sent_as_file, clip):
            path.write_bytes(b"x")
        origin_payload = {
            "messages": [
                {
                    "media_files": [
                        {"media_kind": "photo", "mime_type": None, "content_type": "application/octet-stream", "file_path": str(photo)},
                        {"media_kind": "document", "mime_type": "application/octet-stream", "content_type": "application/octet-stream", "file_path": str(sent_as_file)},
                        {"media_kind": "video", "mime_type": "video/mp4", "content_type": "video/mp4", "file_path": str(clip)},
                    ]
                }
            ]
        }

        expected = [str(photo), str(sent_as_file)]
        self.assertEqual(_origin_image_paths(origin_payload), expected)
        self.assertEqual(_collect_image_paths({"point_origins": [origin_payload]}), expected)

    def test_daily_delivery_accepts_sqlite_telegram_management_account(self) -> None:
        self.config.telegram.accounts.append(
            TelegramAccountConfig(
                account_id="credential-template",
                api_id=123,
                api_hash="template-hash",
                session_name="credential-template",
                session_dir=self.root / "template-sessions",
            )
        )
        self.store.upsert_account(
            AccountRecord(
                source=SOURCE_TELEGRAM,
                account_id="runtime-account",
                display_name="Runtime Account",
                kind="telegram",
            )
        )
        self.store.upsert_account_auth(
            AccountAuthRecord(
                source=SOURCE_TELEGRAM,
                account_id="runtime-account",
                auth_state="authorized",
                session_name="runtime-session",
                session_dir="runtime-sessions",
            )
        )

        stored = update_daily_summary_delivery(
            self.store,
            self.config,
            {
                "enabled": True,
                "account_id": "runtime-account",
                "origin_id": -9001,
                "topic_id": 42,
            },
        )
        resolved = resolve_daily_summary_delivery(self.store, self.config)

        self.assertTrue(stored["enabled"])
        self.assertEqual(resolved.account_id, "runtime-account")
        self.assertEqual(resolved.origin_id, -9001)
        self.assertEqual(resolved.topic_id, 42)

    def test_daily_delivery_rejects_non_telegram_management_account(self) -> None:
        self.store.upsert_account(
            AccountRecord(
                source="other",
                account_id="shared-id",
                display_name="Other Account",
                kind="other",
            )
        )

        with self.assertRaisesRegex(ValueError, "Unknown account_id: shared-id"):
            update_daily_summary_delivery(
                self.store,
                self.config,
                {"enabled": True, "account_id": "shared-id", "origin_id": -9001},
            )

    def test_daily_delivery_keeps_yaml_account_compatibility(self) -> None:
        self.config.telegram.accounts.append(
            TelegramAccountConfig(
                account_id="configured-account",
                api_id=1,
                api_hash="test",
                session_name="configured-account",
                session_dir=self.root / "sessions",
            )
        )

        update_daily_summary_delivery(
            self.store,
            self.config,
            {"enabled": True, "account_id": "configured-account", "origin_id": -9002},
        )

        self.assertEqual(
            resolve_daily_summary_delivery(self.store, self.config).account_id,
            "configured-account",
        )

    def test_daily_package_adds_telegram_deeplinks_for_message_links(self) -> None:
        self._origin(-8001, "Public Link", "info")
        self._origin(-1001234567890, "Private Link", "info")
        for chat_id, message_id, permalink in (
            (-8001, 42, "https://t.me/example_channel/42"),
            (-1001234567890, 99, "https://t.me/c/1234567890/99"),
        ):
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=chat_id,
                    message_id=message_id,
                    sent_at="2026-07-03T01:00:00+00:00",
                    ingested_at=utc_now_iso(),
                    text=f"linked message {message_id}",
                    permalink=permalink,
                ),
                event_type="new",
            )

        package = build_daily_package(self.store, self.config, run_date="2026-07-03", timezone_name="UTC", scope={"account_id": "main"})
        payload = json.loads(Path(package["package_json_path"]).read_text(encoding="utf-8"))
        messages = {
            message["message_id"]: message
            for group in payload["normal_groups"]
            for origin in group["origins"]
            for message in origin["messages"]
        }

        self.assertEqual(messages[42]["telegram_deeplink"], "tg://resolve?domain=example_channel&post=42")
        self.assertEqual(messages[99]["telegram_deeplink"], "tg://privatepost?channel=1234567890&post=99")

    def test_daily_package_preserves_sticker_emoji_without_media_file(self) -> None:
        self._origin(-8040, "Sticker Source", "info")
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-8040,
                message_id=7,
                sent_at="2026-07-03T01:00:00+00:00",
                ingested_at=utc_now_iso(),
                text="🙂",
                has_media=False,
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
        message = payload["point_origins"][0]["messages"][0]
        self.assertEqual(message["text"], "🙂")
        self.assertFalse(message["has_media"])
        self.assertIsNone(message["media_kind"])
        self.assertEqual(message["media_files"], [])
        self.assertEqual(payload["stats"]["message_count"], 1)
        self.assertEqual(payload["stats"]["media_count"], 0)
        origin_markdown = "\n".join(
            path.read_text(encoding="utf-8")
            for path in (Path(package["output_dir"]) / "point-origins").glob("*.md")
        )
        self.assertIn(": 🙂", origin_markdown)

    def test_daily_package_pages_through_complete_origin_history(self) -> None:
        self._origin(-8050, "Paged Origin", "info")
        for message_id in range(1, 6):
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=-8050,
                    message_id=message_id,
                    sent_at=f"2026-07-03T01:0{message_id}:00+00:00",
                    ingested_at=utc_now_iso(),
                    text=f"paged message {message_id}",
                ),
                event_type="new",
            )

        with patch("tele_mess_core.daily.PACKAGE_MESSAGE_PAGE_SIZE", 2):
            package = build_daily_package(
                self.store,
                self.config,
                run_date="2026-07-03",
                timezone_name="UTC",
                scope={"account_id": "main"},
            )

        payload = json.loads(Path(package["package_json_path"]).read_text(encoding="utf-8"))
        point_messages = payload["point_origins"][0]["messages"]
        self.assertEqual([item["message_id"] for item in point_messages], [1, 2, 3, 4, 5])
        self.assertEqual(payload["stats"]["message_count"], 5)

    def test_important_origin_prompt_includes_all_messages_past_normal_limit(self) -> None:
        self._origin(-7001, "Important Full", "trade,info", important=True)
        for index in range(205):
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=-7001,
                    message_id=index + 1,
                    sent_at=f"2026-07-03T01:{index % 60:02d}:00+00:00",
                    ingested_at=utc_now_iso(),
                    text=f"important payload {index + 1}",
                ),
                event_type="new",
            )

        package = build_daily_package(self.store, self.config, run_date="2026-07-03", timezone_name="UTC", scope={"account_id": "main"})
        summary = run_daily_summary(self.store, self.config, package_run_id=package["run_id"])

        prompt_files = list((Path(summary["output_dir"]) / "stages" / "important-origins").glob("*.prompt.md"))
        self.assertEqual(len(prompt_files), 1)
        prompt_text = prompt_files[0].read_text(encoding="utf-8")
        json_start = prompt_text.index("{\n")
        prompt_payload, _ = json.JSONDecoder().raw_decode(prompt_text, json_start)
        self.assertEqual(prompt_payload["message_count"], 205)
        self.assertEqual(prompt_payload["truncated_message_count"], 0)
        by_id = {msg["message_id"]: msg["text"] for msg in prompt_payload["messages"]}
        self.assertEqual(sorted(by_id), list(range(1, 206)))
        self.assertEqual(by_id[1], "important payload 1")
        self.assertEqual(by_id[205], "important payload 205")
        self.assertIn("stages/important-origins", prompt_files[0].as_posix())

    def test_daily_package_skips_origins_without_messages_in_window(self) -> None:
        self._origin(-6001, "Active Web3", "web3,info")
        self._origin(-6002, "Silent Web3", "web3,info")
        self._origin(-6003, "Silent Important", "trade,info", important=True)
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-6001,
                message_id=1,
                sent_at="2026-07-03T01:00:00+00:00",
                ingested_at=utc_now_iso(),
                text="active payload",
            ),
            event_type="new",
        )
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-6002,
                message_id=1,
                sent_at="2026-07-01T01:00:00+00:00",
                ingested_at=utc_now_iso(),
                text="old payload",
            ),
            event_type="new",
        )

        package = build_daily_package(self.store, self.config, run_date="2026-07-03", timezone_name="UTC", scope={"account_id": "main"})

        payload = json.loads(Path(package["package_json_path"]).read_text(encoding="utf-8"))
        self.assertEqual(payload["stats"]["origin_count"], 1)
        self.assertEqual(payload["stats"]["message_count"], 1)
        self.assertEqual(payload["important_origins"], [])
        groups = {group["name"]: group for group in payload["normal_groups"]}
        self.assertEqual(list(groups), ["web3,info"])
        self.assertEqual([origin["origin"]["origin_id"] for origin in groups["web3,info"]["origins"]], [-6001])

        summary = run_daily_summary(self.store, self.config, package_run_id=package["run_id"])
        self.assertEqual(summary["group_count"], 1)
        records = self.store.list_daily_summary_records(package_run_id=package["run_id"])
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["record_type"], "point_daily")
        self.assertEqual(records[0]["tags_csv"], "point")

    def test_schedule_update_writes_systemd_user_timer_files(self) -> None:
        workspace = self.root / "Mac Workspace"
        self.config.workspace_dir = workspace
        schedule = update_daily_package_schedule(
            self.store,
            self.config,
            {
                "enabled": True,
                "time_of_day": "09:15",
                "timezone": "UTC",
                "scope": {"tag_groups": ["ai info"]},
            },
        )

        self.assertTrue(schedule["installed"])
        self.assertEqual(schedule["last_error"], None)
        timer = self.root / "systemd-user" / "tele-mess-core-daily-package.timer"
        service = self.root / "systemd-user" / "tele-mess-core-daily-package.service"
        self.assertIn("OnCalendar=*-*-* 09:15:00 UTC", timer.read_text(encoding="utf-8"))
        service_text = service.read_text(encoding="utf-8")
        self.assertIn("daily-run", service_text)
        self.assertIn("TimeoutStartSec=0", service_text)
        exec_start = next(line.removeprefix("ExecStart=") for line in service_text.splitlines() if line.startswith("ExecStart="))
        command = shlex.split(exec_start)
        self.assertEqual(command[command.index("--workspace") + 1], str(workspace))
        self.assertEqual(command[command.index("--config") + 1], str(self.config.config_path))
        self.assertIn("--enqueue-only", command)

    def test_topics_group_with_parent_tags_unless_explicitly_different_or_important(self) -> None:
        self._origin(-2001, "Parent Group", "web3,info")
        for topic_id, title, tags, important in (
            (10, "Blank Topic", None, False),
            (11, "Same Topic", "web3,info", False),
            (12, "AI Topic", "ai,info", False),
            (13, "Important Topic", None, True),
        ):
            self.store.upsert_origin(
                OriginRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    origin_id=-2001,
                    topic_id=topic_id,
                    parent_origin_id=-2001,
                    origin_type="topic",
                    title=title,
                    important=important,
                )
            )
            self.store.set_backup_policy(
                BackupPolicyRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    origin_id=-2001,
                    topic_id=topic_id,
                    enabled=True,
                    tags=tags,
                )
            )
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=-2001,
                    topic_id=topic_id,
                    message_id=topic_id,
                    sent_at="2026-07-03T01:00:00+00:00",
                    ingested_at=utc_now_iso(),
                    text=f"{title} payload",
                ),
                event_type="new",
            )
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-2001,
                message_id=1,
                sent_at="2026-07-03T01:00:00+00:00",
                ingested_at=utc_now_iso(),
                text="parent payload",
            ),
            event_type="new",
        )

        package = build_daily_package(
            self.store,
            self.config,
            run_date="2026-07-03",
            timezone_name="UTC",
            scope={"account_id": "main", "tag_groups": ["web3 info", "ai info"]},
        )

        payload = json.loads(Path(package["package_json_path"]).read_text(encoding="utf-8"))
        groups = {group["name"]: group for group in payload["normal_groups"]}
        web3_origins = {
            (origin["origin"]["origin_id"], origin["origin"]["topic_id"])
            for origin in groups["web3 info"]["origins"]
        }
        ai_origins = {
            (origin["origin"]["origin_id"], origin["origin"]["topic_id"])
            for origin in groups["ai info"]["origins"]
        }
        self.assertEqual(web3_origins, {(-2001, 0), (-2001, 10), (-2001, 11)})
        self.assertEqual(ai_origins, {(-2001, 12)})
        blank_topic = next(
            origin["origin"]
            for origin in groups["web3 info"]["origins"]
            if origin["origin"]["topic_id"] == 10
        )
        self.assertEqual(blank_topic["tags"], ["web3", "info"])
        self.assertEqual(blank_topic["local_tags"], [])
        self.assertEqual(blank_topic["tag_grouping"], "parent")
        self.assertEqual(
            [(origin["origin"]["origin_id"], origin["origin"]["topic_id"]) for origin in payload["important_origins"]],
            [(-2001, 13)],
        )

    def test_daily_package_unified_topic_policy_excludes_disabled_archived_and_includes_important_only_topic(self) -> None:
        self._origin(-4001, "Forum Parent", "web3,info")
        for topic_id, title, important in (
            (10, "Normal Inherited", False),
            (11, "Important Only", True),
            (12, "Disabled Topic", False),
            (13, "Archived Topic", False),
            (14, "AI Topic", False),
        ):
            self.store.upsert_origin(
                OriginRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    origin_id=-4001,
                    topic_id=topic_id,
                    parent_origin_id=-4001,
                    origin_type="topic",
                    title=title,
                    important=important,
                )
            )
        # Topic 10 & 11 have NO own backup_policy (pure inheritance from parent).
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", -4001, topic_id=12, enabled=False)
        )
        self.store.archive_origin(SOURCE_TELEGRAM, "main", -4001, topic_id=13, archived=True)
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", -4001, topic_id=14, enabled=True, tags="ai,info")
        )
        # Topic 15 has no origins row, only a disabled backup_policy row.
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", -4001, topic_id=15, enabled=False)
        )

        for msg_id, tid, text in (
            (1, None, "parent general"),
            (10, 10, "inherited normal"),
            (11, 11, "important only msg"),
            (12, 12, "disabled topic msg"),
            (13, 13, "archived topic msg"),
            (14, 14, "ai topic msg"),
            (15, 15, "policy-only disabled msg"),
        ):
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=-4001,
                    topic_id=tid,
                    message_id=msg_id,
                    sent_at="2026-07-03T02:00:00+00:00",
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
            scope={"account_id": "main", "tag_groups": ["web3 info", "ai info"]},
        )
        payload = json.loads(Path(package["package_json_path"]).read_text(encoding="utf-8"))
        groups = {group["name"]: group for group in payload["normal_groups"]}

        # Parent rolls up general + normal inherited topic 10, and excludes topics 11, 12, 13, 14, 15.
        parent_pkg = next(o for o in groups["web3 info"]["origins"] if o["origin"]["topic_id"] == 0)
        self.assertEqual([m["message_id"] for m in parent_pkg["messages"]], [1, 10])
        self.assertEqual(len(groups["web3 info"]["origins"]), 1)

        # Important-only topic 11 (without its own backup_policy) is selected as important_origin.
        self.assertEqual(
            [(o["origin"]["origin_id"], o["origin"]["topic_id"]) for o in payload["important_origins"]],
            [(-4001, 11)],
        )
        self.assertEqual([m["message_id"] for m in payload["important_origins"][0]["messages"]], [11])

        # AI topic 14 is in ai info only.
        ai_pkg = groups["ai info"]["origins"][0]
        self.assertEqual(ai_pkg["origin"]["topic_id"], 14)
        self.assertEqual([m["message_id"] for m in ai_pkg["messages"]], [14])

        # Disabled/archived topics (12, 13, 15) must never appear in point_origins either.
        all_point_msg_ids = {
            m["message_id"]
            for origin_pkg in payload["point_origins"]
            for m in origin_pkg["messages"]
        }
        self.assertEqual(all_point_msg_ids, {1, 10, 11, 14})

        # Tag-filtered scope for web3 must NOT leak topic 14 (ai) into parent.
        web3_only = build_daily_package(
            self.store,
            self.config,
            run_date="2026-07-03",
            timezone_name="UTC",
            scope={"account_id": "main", "tags": "web3"},
        )
        web3_payload = json.loads(Path(web3_only["package_json_path"]).read_text(encoding="utf-8"))
        web3_point_ids = {
            m["message_id"]
            for origin_pkg in web3_payload["point_origins"]
            for m in origin_pkg["messages"]
        }
        self.assertEqual(web3_point_ids, {1, 10, 11})

        # Explicit topic_id scope selects an inherited normal topic via its effective policy.
        topic10_only = build_daily_package(
            self.store,
            self.config,
            run_date="2026-07-03",
            timezone_name="UTC",
            scope={"account_id": "main", "origin_id": -4001, "topic_id": 10},
        )
        topic10_payload = json.loads(Path(topic10_only["package_json_path"]).read_text(encoding="utf-8"))
        self.assertEqual(
            [m["message_id"] for o in topic10_payload["point_origins"] for m in o["messages"]],
            [10],
        )

    def test_daily_package_policy_only_topic_and_policy_only_parent_preserve_tag_isolation(self) -> None:
        # Case A: parent has origins + web3 policy; topic 20 has ONLY enabled ai policy (no origins row).
        self._origin(-4010, "Web3 Parent", "web3")
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", -4010, topic_id=20, enabled=True, tags="ai")
        )
        for mid, tid, text in ((1, None, "parent msg"), (20, 20, "ai-only topic msg")):
            self.store.upsert_message(
                MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id="main",
                    chat_id=-4010,
                    topic_id=tid,
                    message_id=mid,
                    sent_at="2026-07-03T02:00:00+00:00",
                    ingested_at=utc_now_iso(),
                    text=text,
                ),
                event_type="new",
            )

        web3_pkg = build_daily_package(
            self.store,
            self.config,
            run_date="2026-07-03",
            timezone_name="UTC",
            scope={"account_id": "main", "tags": "web3"},
        )
        web3_payload = json.loads(Path(web3_pkg["package_json_path"]).read_text(encoding="utf-8"))
        self.assertEqual(
            [m["message_id"] for o in web3_payload["point_origins"] for m in o["messages"]],
            [1],
        )

        ai_pkg = build_daily_package(
            self.store,
            self.config,
            run_date="2026-07-03",
            timezone_name="UTC",
            scope={"account_id": "main", "tags": "ai"},
        )
        ai_payload = json.loads(Path(ai_pkg["package_json_path"]).read_text(encoding="utf-8"))
        self.assertEqual(
            [m["message_id"] for o in ai_payload["point_origins"] for m in o["messages"]],
            [20],
        )

        # Case B: parent has ONLY backup_policy (no origins row); child topic 30 has origins row inheriting parent.
        self.store.set_backup_policy(
            BackupPolicyRecord(SOURCE_TELEGRAM, "main", -4011, enabled=True, tags="web3")
        )
        self.store.upsert_origin(
            OriginRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                origin_id=-4011,
                topic_id=30,
                parent_origin_id=-4011,
                origin_type="topic",
                title="Inherited Without Parent Row",
            )
        )
        self.store.upsert_message(
            MessageRecord(
                source=SOURCE_TELEGRAM,
                account_id="main",
                chat_id=-4011,
                topic_id=30,
                message_id=30,
                sent_at="2026-07-03T02:00:00+00:00",
                ingested_at=utc_now_iso(),
                text="inherited topic msg",
            ),
            event_type="new",
        )
        topic30_pkg = build_daily_package(
            self.store,
            self.config,
            run_date="2026-07-03",
            timezone_name="UTC",
            scope={"account_id": "main", "origin_id": -4011, "topic_id": 30, "tags": "web3"},
        )
        topic30_payload = json.loads(Path(topic30_pkg["package_json_path"]).read_text(encoding="utf-8"))
        self.assertEqual(
            [m["message_id"] for o in topic30_payload["point_origins"] for m in o["messages"]],
            [30],
        )


if __name__ == "__main__":
    unittest.main()
