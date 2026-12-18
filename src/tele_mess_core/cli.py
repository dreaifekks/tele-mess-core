from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
from pathlib import Path
import sys
from typing import TYPE_CHECKING, Any

from tele_mess_core.archive import ArchiveStore
from tele_mess_core.models import (
    AccountAuthRecord,
    AccountRecord,
    MessageRecord,
    SOURCE_TELEGRAM,
    utc_now_iso,
)
from tele_mess_core.server import SyncApiServer
from tele_mess_core.runtime_paths import RuntimePathSelection, resolve_runtime_paths

if TYPE_CHECKING:
    from tele_mess_core.config import AppConfig


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Telegram message archive core")
    parser.add_argument("--config", help="Path to config YAML")
    parser.add_argument(
        "--workspace",
        "--work-dir",
        dest="workspace",
        help="Stable instance root used for config discovery and relative config paths",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def add_config_arg(subparser: argparse.ArgumentParser, *, visible: bool = False) -> None:
        subparser.add_argument(
            "--config",
            default=argparse.SUPPRESS,
            help="Path to config YAML" if visible else argparse.SUPPRESS,
        )
        subparser.add_argument(
            "--workspace",
            "--work-dir",
            dest="workspace",
            default=argparse.SUPPRESS,
            help=(
                "Stable instance root used for config discovery and relative config paths"
                if visible
                else argparse.SUPPRESS
            ),
        )

    add_config_arg(sub.add_parser("init-db", help="Initialize the SQLite archive"))

    upgrade_parser = sub.add_parser(
        "upgrade-db",
        help="Run phased offline schema upgrade, optional raw_json/operation cleanup, and VACUUM INTO compaction",
    )
    add_config_arg(upgrade_parser, visible=True)
    upgrade_parser.add_argument("--batch-size", type=int, default=5000, help="Row batch size for phased migration updates")
    upgrade_parser.add_argument(
        "--clear-expired-raw-json",
        action="store_true",
        help="Clear expired messages.raw_json in the same migration pass",
    )
    upgrade_parser.add_argument(
        "--retention-days",
        type=int,
        help="Retention days when --clear-expired-raw-json is set. Defaults to storage.raw_json_retention_days.",
    )
    upgrade_parser.add_argument(
        "--clear-plain-text-raw-json",
        action="store_true",
        help="Clear non-imported Telegram plain-text messages.raw_json in the same migration pass",
    )
    upgrade_parser.add_argument(
        "--prune-ok-operations-days",
        type=int,
        help="Delete operation_events with status='ok' older than this many days",
    )
    upgrade_parser.add_argument(
        "--vacuum-into",
        help="Write a verified compacted SQLite copy to this path via VACUUM INTO",
    )
    upgrade_parser.add_argument(
        "--replace",
        action="store_true",
        help="Atomically replace the configured archive database with the verified --vacuum-into file",
    )

    add_config_arg(
        sub.add_parser(
            "serve-api",
            help="Run HTTP API, durable daily worker, and Telegram clients without ingestion",
        )
    )
    add_config_arg(sub.add_parser("run-telegram", help="Run only Telegram ingestion"))
    add_config_arg(sub.add_parser("run-server", help="Run Telegram ingestion and sync API"))
    local_parser = sub.add_parser(
        "run-local",
        help="Run Telegram ingestion and durable jobs locally without HTTP by default",
    )
    add_config_arg(local_parser, visible=True)
    local_parser.add_argument(
        "--web",
        action="store_true",
        help="Also start the configured HTTP API and built-in web console",
    )
    paths_parser = sub.add_parser("paths", help="Print resolved local workspace paths without opening the database")
    add_config_arg(paths_parser, visible=True)
    smoke_parser = sub.add_parser("smoke-telegram", help="Check Telegram account auth and optional live discovery")
    add_config_arg(smoke_parser)
    smoke_parser.add_argument("--account-id", help="Configured Telegram account ID to check")
    smoke_parser.add_argument("--discover-origins", action="store_true", help="Run live origin discovery after auth status")
    smoke_parser.add_argument("--topic-limit", type=int, default=20, help="Max forum topics to inspect during discovery")

    daily_package_parser = sub.add_parser("daily-package", help="Generate a daily package from archived messages")
    add_config_arg(daily_package_parser)
    daily_package_parser.add_argument("--date", help="Local package date in YYYY-MM-DD. Defaults to yesterday in the target timezone.")
    daily_package_parser.add_argument("--timezone", help="Timezone for the local day window")
    daily_package_parser.add_argument("--account-id", help="Filter to one account")
    daily_package_parser.add_argument("--origin-id", type=int, help="Filter to one origin")
    daily_package_parser.add_argument("--topic-id", type=int, help="Filter to one topic")
    daily_package_parser.add_argument("--tags", help="Comma-separated tags that all selected origins must have")
    daily_package_parser.add_argument("--tag-group", action="append", default=[], help="Tag group such as 'web3 info'. Repeatable.")
    daily_package_parser.add_argument("--scheduled", action="store_true", help="Use saved daily package schedule scope/timezone")

    daily_summary_parser = sub.add_parser("daily-summary", help="Run AI analysis for a daily package")
    add_config_arg(daily_summary_parser)
    daily_summary_parser.add_argument("--package-run-id", help="Daily package run ID to summarize")
    daily_summary_parser.add_argument("--date", help="Local package date in YYYY-MM-DD when no package run is supplied")
    daily_summary_parser.add_argument("--timezone", help="Timezone for the local day window")
    daily_summary_parser.add_argument("--account-id", help="Filter to one account when building a package first")
    daily_summary_parser.add_argument("--origin-id", type=int, help="Filter to one origin when building a package first")
    daily_summary_parser.add_argument("--topic-id", type=int, help="Filter to one topic when building a package first")
    daily_summary_parser.add_argument("--tags", help="Comma-separated tags when building a package first")
    daily_summary_parser.add_argument("--tag-group", action="append", default=[], help="Tag group such as 'web3 info'. Repeatable.")
    daily_summary_parser.add_argument("--force", action="store_true", help="Run even when an identical completed job exists")

    daily_run_parser = sub.add_parser("daily-run", help="Generate a daily package and then run its AI summary")
    add_config_arg(daily_run_parser)
    daily_run_parser.add_argument("--date", help="Local package date in YYYY-MM-DD. Defaults to yesterday in the target timezone.")
    daily_run_parser.add_argument("--timezone", help="Timezone for the local day window")
    daily_run_parser.add_argument("--account-id", help="Filter to one account")
    daily_run_parser.add_argument("--origin-id", type=int, help="Filter to one origin")
    daily_run_parser.add_argument("--topic-id", type=int, help="Filter to one topic")
    daily_run_parser.add_argument("--tags", help="Comma-separated tags that all selected origins must have")
    daily_run_parser.add_argument("--tag-group", action="append", default=[], help="Tag group such as 'web3 info'. Repeatable.")
    daily_run_parser.add_argument("--scheduled", action="store_true", help="Use saved daily package schedule scope/timezone")
    daily_run_parser.add_argument(
        "--enqueue-only",
        action="store_true",
        help="Persist the durable job and exit so a running core service executes it",
    )
    daily_run_parser.add_argument("--force", action="store_true", help="Run even when an identical completed job exists")

    daily_schedule_parser = sub.add_parser("daily-schedule", help="Install or remove the system daily package timer")
    add_config_arg(daily_schedule_parser)
    daily_schedule_sub = daily_schedule_parser.add_subparsers(dest="daily_schedule_command", required=True)
    daily_schedule_install = daily_schedule_sub.add_parser("install", help="Write and optionally activate the systemd user timer")
    daily_schedule_install.add_argument("--activate-systemd", action="store_true", help="Run systemctl --user enable/disable after writing timer files")
    daily_schedule_remove = daily_schedule_sub.add_parser("remove", help="Disable the saved daily schedule and rewrite timer files")
    daily_schedule_remove.add_argument("--activate-systemd", action="store_true", help="Run systemctl --user disable after writing timer files")

    cleanup_parser = sub.add_parser("cleanup-raw-json", help="Clear old raw Telegram JSON payloads from message rows")
    add_config_arg(cleanup_parser)
    cleanup_parser.add_argument("--retention-days", type=int, help="Days of messages.raw_json to keep. Defaults to storage.raw_json_retention_days.")
    cleanup_parser.add_argument("--cutoff-sent-at", help="Explicit sent_at cutoff; raw_json older than this value is cleared.")
    cleanup_parser.add_argument("--clear-plain-text", action="store_true", help="Also clear non-imported Telegram plain-text messages.raw_json")
    cleanup_parser.add_argument("--clear-user-raw", action="store_true", help="Also clear users.raw_json")
    cleanup_parser.add_argument("--prune-ok-operations-days", type=int, help="Also prune operation_events with status='ok' older than N days")
    cleanup_parser.add_argument("--dry-run", action="store_true", help="Report eligible rows without modifying the database")
    cleanup_parser.add_argument("--no-upgrade", action="store_true", help="Inspect or clean an existing v22+ database without running Schema v23 migration")
    cleanup_parser.add_argument("--vacuum", action="store_true", help="Run in-place VACUUM after cleanup")
    cleanup_parser.add_argument("--vacuum-into", help="Write a verified compacted SQLite copy via VACUUM INTO instead of in-place VACUUM")

    cleanup_pkg_parser = sub.add_parser(
        "cleanup-daily-packages",
        help="Prune expired daily-packages intermediate files while keeping SQLite reports and points",
    )
    add_config_arg(cleanup_pkg_parser, visible=True)
    cleanup_pkg_parser.add_argument("--retention-days", type=int, default=14, help="Days of completed daily package directories to keep. Defaults to 14.")
    cleanup_pkg_parser.add_argument("--cutoff-finished-at", help="Explicit ISO timestamp cutoff for package/summary completion age")
    cleanup_pkg_parser.add_argument("--dry-run", action="store_true", help="Report eligible package runs without deleting files")
    cleanup_pkg_parser.add_argument(
        "--no-upgrade",
        action="store_true",
        help="Operate on an existing v22+ database without running Schema v23 migration first",
    )

    cleanup_media_parser = sub.add_parser(
        "cleanup-media",
        help="Audit/quarantine/delete unreferenced media files and hardlink-dedup identical referenced files (dry-run by default)",
    )
    add_config_arg(cleanup_media_parser, visible=True)
    cleanup_media_parser.add_argument(
        "--unreferenced",
        choices=("report", "quarantine", "delete"),
        default="report",
        help="How to handle regular files under media/ not referenced by media_files, pending jobs, or retained packages",
    )
    cleanup_media_parser.add_argument("--quarantine-dir", help="Destination directory when --unreferenced=quarantine")
    cleanup_media_parser.add_argument("--dedup-hardlinks", action="store_true", help="Hardlink-deduplicate identical referenced media files on the same filesystem")
    cleanup_media_parser.add_argument("--apply", action="store_true", help="Execute mutations (defaults to dry-run when omitted)")
    cleanup_media_parser.add_argument("--dry-run", action="store_true", help="Explicitly run in dry-run mode")
    cleanup_media_parser.add_argument("--no-upgrade", action="store_true", help="Operate on an existing v22+ database without running Schema v23 migration")
    cleanup_media_parser.add_argument("--allow-empty-archive", action="store_true", help="Allow quarantine/delete of unreferenced media even when the archive has 0 messages and 0 tracked media")

    cleanup_schedule_parser = sub.add_parser("raw-json-cleanup-schedule", help="Install or remove the system raw JSON cleanup timer")
    add_config_arg(cleanup_schedule_parser)
    cleanup_schedule_sub = cleanup_schedule_parser.add_subparsers(dest="raw_json_cleanup_schedule_command", required=True)
    cleanup_schedule_install = cleanup_schedule_sub.add_parser("install", help="Write and optionally activate the systemd user timer")
    cleanup_schedule_install.add_argument("--retention-days", type=int, help="Days of messages.raw_json to keep. Defaults to storage.raw_json_retention_days.")
    cleanup_schedule_install.add_argument("--on-calendar", default="weekly", help="systemd OnCalendar expression. Defaults to weekly.")
    cleanup_schedule_install.add_argument("--cli-path", help="Executable path to write into the systemd service. Defaults to daily.cli_path.")
    cleanup_schedule_install.add_argument("--vacuum", action="store_true", help="Run VACUUM after scheduled cleanup")
    cleanup_schedule_install.add_argument("--activate-systemd", action="store_true", help="Run systemctl --user enable --now after writing timer files")
    cleanup_schedule_remove = cleanup_schedule_sub.add_parser("remove", help="Remove the systemd user timer files")
    cleanup_schedule_remove.add_argument("--activate-systemd", action="store_true", help="Run systemctl --user disable --now before removing timer files")

    import_parser = sub.add_parser("import-ndjson", help="Import legacy .bak NDJSON messages")
    add_config_arg(import_parser)
    import_parser.add_argument("path", help="NDJSON backup file")
    import_parser.add_argument("--chat-id", type=int, required=True, help="Chat ID to attach imported messages to")
    import_parser.add_argument("--account-id", default="default", help="Account ID for imported messages")

    docs_parser = sub.add_parser("generate-api-docs", help="Generate static API reference files")
    docs_parser.add_argument("--output-dir", default="docs", help="Directory for generated docs")
    docs_parser.add_argument("--check", action="store_true", help="Fail if generated docs are not current")

    args = parser.parse_args(argv)
    if args.command == "generate-api-docs":
        return _generate_api_docs(Path(args.output_dir), args.check)

    from tele_mess_core.config import load_config
    from tele_mess_core.logging_setup import setup_logging

    path_selection = resolve_runtime_paths(
        getattr(args, "config", None),
        getattr(args, "workspace", None),
        local_mode=args.command in {"run-local", "paths"},
    )
    if not path_selection.config_path.is_file():
        print(
            f"Config not found: {path_selection.config_path}\n"
            "Pass --config, set TELE_MESS_CORE_CONFIG, or place config.yml in the workspace.",
            file=sys.stderr,
        )
        if args.command == "paths":
            print(json.dumps(_paths_payload(path_selection), ensure_ascii=False, indent=2))
        return 2
    config = load_config(path_selection.config_path, workspace_dir=path_selection.workspace_dir)
    if args.command == "paths":
        print(json.dumps(_paths_payload(path_selection, config), ensure_ascii=False, indent=2))
        return 0

    is_maintenance_command = args.command in {
        "upgrade-db",
        "cleanup-daily-packages",
        "cleanup-raw-json",
        "cleanup-media",
    }
    if is_maintenance_command:
        db_candidate = config.storage.database.expanduser()
        if not db_candidate.is_file() or db_candidate.stat().st_size == 0:
            print(
                f"Archive database not found or empty: {db_candidate}\n"
                "Verify storage.database or run init-db before executing maintenance commands.",
                file=sys.stderr,
            )
            return 2

    logger = setup_logging(config.logging)

    if args.command == "upgrade-db":
        _upgrade_db(config, args)
        return 0

    is_maintenance_dry_run = bool(
        (args.command == "cleanup-daily-packages" and bool(args.dry_run))
        or (args.command == "cleanup-raw-json" and bool(args.dry_run))
        or (args.command == "cleanup-media" and (bool(args.dry_run) or not bool(args.apply)))
    )
    skip_schema_upgrade = bool(
        args.command in {"cleanup-daily-packages", "cleanup-raw-json", "cleanup-media"}
        and (bool(getattr(args, "no_upgrade", False)) or is_maintenance_dry_run)
    )
    store = ArchiveStore(
        config.storage.database,
        _hold_shared_lock=not is_maintenance_dry_run,
        create_if_missing=not is_maintenance_command,
        read_only=is_maintenance_dry_run,
    )
    try:
        if skip_schema_upgrade:
            store.validate_compatible_without_upgrade(
                min_version=22,
                read_only=is_maintenance_dry_run,
            )
        else:
            store.initialize()
            if not is_maintenance_dry_run:
                _sync_configured_accounts(store, config)
    except Exception:
        store.close()
        raise

    try:
        if args.command == "init-db":
            logger.info("Initialized archive at %s", config.storage.database)
            return 0
        if args.command == "serve-api":
            return _run_async(_run_core(config, store, web=True, ingest=False))
        if args.command == "run-telegram":
            return _run_async(_run_telegram(config, store))
        if args.command == "run-server":
            return _run_async(_run_server(config, store))
        if args.command == "run-local":
            logger.info(
                "Starting local mode with workspace=%s web=%s",
                path_selection.workspace_dir,
                "enabled" if args.web else "disabled",
            )
            return _run_async(_run_local(config, store, web=bool(args.web)))
        if args.command == "smoke-telegram":
            return _run_async(_smoke_telegram(config, store, args.account_id, args.discover_origins, args.topic_limit))
        if args.command == "daily-package":
            _daily_package(config, store, args)
            return 0
        if args.command == "daily-summary":
            return _daily_summary(config, store, args)
        if args.command == "daily-run":
            return _daily_run(config, store, args)
        if args.command == "daily-schedule":
            _daily_schedule(config, store, args)
            return 0
        if args.command == "cleanup-raw-json":
            _cleanup_raw_json(config, store, args)
            return 0
        if args.command == "cleanup-daily-packages":
            _cleanup_daily_packages(config, store, args)
            return 0
        if args.command == "cleanup-media":
            _cleanup_media(config, store, args)
            return 0
        if args.command == "raw-json-cleanup-schedule":
            _raw_json_cleanup_schedule(config, args)
            return 0
        if args.command == "import-ndjson":
            _import_ndjson(store, Path(args.path), args.chat_id, args.account_id)
            logger.info("Imported %s", args.path)
            return 0
    finally:
        store.close()

    parser.error(f"Unknown command: {args.command}")
    return 2


def _generate_api_docs(output_dir: Path, check: bool = False) -> int:
    from tele_mess_core.server.contracts import agent_markdown_document, markdown_document, openapi_json

    files = {
        output_dir / "api.md": markdown_document(),
        output_dir / "api-agent.md": agent_markdown_document(),
        output_dir / "openapi.json": openapi_json(),
    }
    if check:
        stale: list[Path] = []
        missing: list[Path] = []
        for path, expected in files.items():
            if not path.exists():
                missing.append(path)
                continue
            if path.read_text(encoding="utf-8") != expected:
                stale.append(path)
        if missing or stale:
            for path in missing:
                print(f"missing generated API doc: {path}")
            for path in stale:
                print(f"stale generated API doc: {path}")
            return 1
        print("API docs are current")
        return 0

    output_dir.mkdir(parents=True, exist_ok=True)
    for path, content in files.items():
        path.write_text(content, encoding="utf-8")
        print(f"wrote {path}")
    return 0


def _paths_payload(
    selection: RuntimePathSelection,
    config: AppConfig | None = None,
) -> dict[str, object]:
    payload: dict[str, object] = {
        "workspace_dir": str(selection.workspace_dir),
        "workspace_source": selection.workspace_source,
        "config_path": str(selection.config_path),
        "config_source": selection.config_source,
        "config_exists": selection.config_path.is_file(),
        "local_web_default": False,
    }
    if config is None:
        return payload
    daily_output_dir = config.daily.output_dir or (config.storage.data_dir / "daily-packages")
    ai_work_dir = config.daily.ai.work_dir or (config.storage.data_dir / "ai-work")
    payload.update(
        {
            "data_dir": str(config.storage.data_dir),
            "database": str(config.storage.database),
            "media_dir": str(config.storage.database.parent / "media"),
            "session_dirs": {
                account.account_id: str(account.session_dir)
                for account in config.telegram.accounts
            },
            "log_file": str(config.logging.file) if config.logging.file else None,
            "daily_output_dir": str(daily_output_dir),
            "ai_work_dir": str(ai_work_dir),
        }
    )
    return payload


def _sync_configured_accounts(store: ArchiveStore, config: AppConfig) -> None:
    now = utc_now_iso()
    existing = {
        (str(item.get("source") or ""), str(item.get("account_id") or "")): item
        for item in store.list_management_accounts()
    }
    for account in config.telegram.accounts:
        store.upsert_account(
            AccountRecord(
                source=SOURCE_TELEGRAM,
                account_id=account.account_id,
                display_name=account.account_id,
                kind="telegram",
                updated_at=now,
            )
        )
        current = existing.get((SOURCE_TELEGRAM, account.account_id))
        if current is None or current.get("auth_state") in {None, "unknown"}:
            session_present = _telethon_session_exists(account.session_dir, account.session_name)
            store.upsert_account_auth(
                AccountAuthRecord(
                    source=SOURCE_TELEGRAM,
                    account_id=account.account_id,
                    auth_state="session_present" if session_present else "needs_login",
                    session_name=account.session_name,
                    session_dir=str(account.session_dir),
                    updated_at=now,
                )
            )


def _telethon_session_exists(session_dir: Path, session_name: str) -> bool:
    base = session_dir / session_name
    return base.exists() or base.with_suffix(".session").exists()


async def _run_telegram(config: AppConfig, store: ArchiveStore) -> None:
    from tele_mess_core.telegram.manager import TelegramRuntimeManager

    if not config.telegram.accounts:
        raise RuntimeError("No telegram.accounts configured")
    runtime = TelegramRuntimeManager(config, store)
    stop_event = asyncio.Event()
    _install_stop_handlers(stop_event)
    await runtime.start()
    try:
        await stop_event.wait()
    finally:
        await runtime.stop()


async def _smoke_telegram(
    config: AppConfig,
    store: ArchiveStore,
    account_id: str | None,
    discover_origins: bool,
    topic_limit: int,
) -> int:
    from tele_mess_core.telegram.manager import TelegramRuntimeManager

    if not config.telegram.accounts:
        raise RuntimeError("No telegram.accounts configured")
    account = config.telegram.accounts[0]
    if account_id:
        matches = [item for item in config.telegram.accounts if item.account_id == account_id]
        if not matches:
            raise RuntimeError(f"Unknown account_id: {account_id}")
        account = matches[0]

    runtime = TelegramRuntimeManager(
        config,
        store,
        ingest=False,
        account_ids={account.account_id},
    )
    await runtime.start()
    try:
        status = await runtime.execute(account.account_id, "auth_status")
        result: dict[str, object] = {
            "account_id": account.account_id,
            "session_name": account.session_name,
            "session_dir": str(account.session_dir),
            "status": status,
        }
        if discover_origins and status.get("authorized"):
            result["discovery"] = await runtime.execute(
                account.account_id,
                "discover_origins",
                include_topics=True,
                topic_limit=topic_limit,
            )
    finally:
        await runtime.stop()
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    return 0 if status.get("authorized") else 1


async def _run_server(config: AppConfig, store: ArchiveStore) -> None:
    await _run_core(config, store, web=True)


async def _run_local(config: AppConfig, store: ArchiveStore, *, web: bool = False) -> None:
    await _run_core(config, store, web=web)


async def _run_core(config: AppConfig, store: ArchiveStore, *, web: bool, ingest: bool = True) -> None:
    from tele_mess_core.daily_jobs import DAILY_WORKER_LOCK_FILENAME, DailyJobWorker, DailyWorkerLock
    from tele_mess_core.telegram.manager import TelegramRuntimeManager

    storage = getattr(config, "storage", None)
    data_dir = getattr(storage, "data_dir", None)
    worker_lock = (
        DailyWorkerLock(
            data_dir / DAILY_WORKER_LOCK_FILENAME,
            owner=f"core:{os.getpid()}",
            mode="service",
        )
        if data_dir is not None
        else None
    )
    runtime = TelegramRuntimeManager(config, store, ingest=ingest)
    daily_worker: DailyJobWorker | None = None
    api: SyncApiServer | None = None
    stop_event = asyncio.Event()
    _install_stop_handlers(stop_event)
    stop_task: asyncio.Task[bool] | None = None
    api_task: asyncio.Task[None] | None = None
    lock_acquired = False
    try:
        if worker_lock is not None:
            while not stop_event.is_set():
                lock_acquired = worker_lock.try_acquire()
                if lock_acquired:
                    break
                await asyncio.sleep(0.05)
            if not lock_acquired:
                return
        await runtime.start()
        if lock_acquired:
            daily_worker = DailyJobWorker(store, config, telegram_runtime=runtime, use_process_lock=False)
        else:
            daily_worker = DailyJobWorker(store, config, telegram_runtime=runtime)
        daily_worker.start()
        stop_task = asyncio.create_task(stop_event.wait(), name="server-stop-signal")
        if web:
            api = SyncApiServer(
                store,
                config.server.host,
                config.server.port,
                config.server.token,
                config,
                allow_unauthenticated_localhost=config.server.allow_unauthenticated_localhost,
                telegram_runtime=runtime,
                daily_worker=daily_worker,
                mcp_token=config.server.mcp_token,
            )
            api.start_background()
            api_task = asyncio.create_task(api.wait_stopped(), name="sync-api-stopped")
            done, pending = await asyncio.wait({stop_task, api_task}, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            if api_task in done and not stop_event.is_set():
                raise RuntimeError("Sync API stopped unexpectedly")
        else:
            await stop_task
    finally:
        try:
            if api is not None:
                api.stop()
        finally:
            try:
                if daily_worker is not None:
                    await asyncio.to_thread(daily_worker.stop)
            finally:
                try:
                    await runtime.stop()
                finally:
                    if lock_acquired and worker_lock is not None:
                        worker_lock.release()
                    for task in (stop_task, api_task):
                        if task is not None and not task.done():
                            task.cancel()
                    await asyncio.gather(
                        *(task for task in (stop_task, api_task) if task is not None),
                        return_exceptions=True,
                    )


def _install_stop_handlers(stop_event: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()

    def request_stop() -> None:
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, request_stop)
        except NotImplementedError:
            pass


def _run_async(coro: object) -> int:
    try:
        result = asyncio.run(coro)  # type: ignore[arg-type]
        return result if isinstance(result, int) else 0
    except KeyboardInterrupt:
        return 130


def _daily_package(config: AppConfig, store: ArchiveStore, args: argparse.Namespace) -> None:
    from tele_mess_core.daily import build_daily_package

    schedule = store.get_daily_package_schedule() if args.scheduled else {}
    scope = dict(schedule.get("scope") or {}) if args.scheduled else {}
    scope.update(_daily_scope_from_args(args))
    timezone_name = args.timezone or schedule.get("timezone") or scope.get("timezone")
    item = build_daily_package(store, config, run_date=args.date, timezone_name=timezone_name, scope=scope)
    print(json.dumps(item, ensure_ascii=False, indent=2, default=str))


def _daily_cli_exit_code(store: ArchiveStore, config: AppConfig, terminal: dict[str, Any]) -> int:
    from tele_mess_core.daily_jobs import DAILY_WORKER_LOCK_FILENAME, DailyWorkerLock

    if terminal.get("status") != "completed":
        return 1
    summary_run_id = str(terminal.get("summary_run_id") or "") or None
    job_id = str(terminal.get("job_id") or "") or None
    if not summary_run_id and not job_id:
        return 0
    outbox = store.list_delivery_outbox(summary_run_id=summary_run_id, job_id=job_id)
    if any(item.get("status") == "failed" for item in outbox):
        return 1
    if any(item.get("status") in {"pending", "retry", "sending"} for item in outbox):
        probe = DailyWorkerLock(
            config.storage.data_dir / DAILY_WORKER_LOCK_FILENAME,
            owner="cli:probe",
            mode="cli",
        )
        if probe.try_acquire():
            probe.release()
            return 1
        holder = probe.read_holder()
        if holder is None or holder.get("mode") != "service":
            return 1
    return 0


def _daily_summary(config: AppConfig, store: ArchiveStore, args: argparse.Namespace) -> int:
    from tele_mess_core.daily_jobs import (
        DailyJobCliInterrupted,
        enqueue_daily_summary_job,
        run_daily_summary_job_from_cli,
    )

    scope = _daily_scope_from_args(args)
    job = enqueue_daily_summary_job(
        store,
        config,
        package_run_id=args.package_run_id,
        run_date=args.date,
        timezone_name=args.timezone,
        scope=scope,
        force=bool(args.force),
    )
    try:
        terminal = run_daily_summary_job_from_cli(
            store,
            config,
            str(job["job_id"]),
            timeout=max(300, config.daily.ai.timeout_seconds * 20),
        )
    except DailyJobCliInterrupted as exc:
        return 128 + exc.signum
    if terminal.get("status") == "completed":
        item = store.get_daily_summary_run(str(terminal.get("summary_run_id") or "")) or terminal
    else:
        item = terminal
    print(json.dumps(item, ensure_ascii=False, indent=2, default=str))
    return _daily_cli_exit_code(store, config, terminal)


def _daily_run(config: AppConfig, store: ArchiveStore, args: argparse.Namespace) -> int:
    from tele_mess_core.daily_jobs import (
        DailyJobCliInterrupted,
        enqueue_daily_summary_job,
        run_daily_summary_job_from_cli,
    )

    schedule = store.get_daily_package_schedule() if args.scheduled else {}
    scope = dict(schedule.get("scope") or {}) if args.scheduled else {}
    scope.update(_daily_scope_from_args(args))
    timezone_name = args.timezone or schedule.get("timezone") or scope.get("timezone")
    job = enqueue_daily_summary_job(
        store,
        config,
        run_date=args.date,
        timezone_name=timezone_name,
        scope=scope,
        force=bool(args.force),
    )
    if args.enqueue_only:
        item = {
            "status": job.get("status"),
            "job_id": job.get("job_id"),
            "package_run_id": job.get("package_run_id"),
            "summary_run_id": job.get("summary_run_id"),
            "date": job.get("date"),
            "timezone": job.get("timezone"),
            "mode": "enqueue-only",
            "error": job.get("error"),
        }
        print(json.dumps(item, ensure_ascii=False, indent=2, default=str))
        return 1 if item.get("status") in {"failed", "canceled"} else 0
    try:
        terminal = run_daily_summary_job_from_cli(
            store,
            config,
            str(job["job_id"]),
            timeout=max(300, config.daily.ai.timeout_seconds * 20),
        )
    except DailyJobCliInterrupted as exc:
        return 128 + exc.signum
    package = store.get_daily_package_run(str(terminal.get("package_run_id") or ""))
    summary = store.get_daily_summary_run(str(terminal.get("summary_run_id") or ""))
    item = {
        "status": terminal.get("status"),
        "job_id": terminal.get("job_id"),
        "package_run_id": terminal.get("package_run_id"),
        "summary_run_id": terminal.get("summary_run_id"),
        "package": package,
        "summary": summary,
        "error": terminal.get("error"),
    }
    print(json.dumps(item, ensure_ascii=False, indent=2, default=str))
    return _daily_cli_exit_code(store, config, terminal)


def _daily_schedule(config: AppConfig, store: ArchiveStore, args: argparse.Namespace) -> None:
    from tele_mess_core.daily import update_daily_package_schedule

    current = store.get_daily_package_schedule()
    payload = dict(current)
    payload["enabled"] = args.daily_schedule_command == "install"
    payload["activate_systemd"] = bool(args.activate_systemd)
    item = update_daily_package_schedule(store, config, payload)
    print(json.dumps(item, ensure_ascii=False, indent=2, default=str))


def _cleanup_raw_json(config: AppConfig, store: ArchiveStore, args: argparse.Namespace) -> None:
    from tele_mess_core.maintenance import cleanup_message_raw_json

    retention_days = args.retention_days or config.storage.raw_json_retention_days
    item = cleanup_message_raw_json(
        store,
        retention_days=retention_days,
        cutoff_sent_at=args.cutoff_sent_at,
        dry_run=bool(args.dry_run),
        vacuum=bool(args.vacuum),
        vacuum_into_path=args.vacuum_into,
        clear_plain_text=bool(args.clear_plain_text),
        clear_user_raw=bool(args.clear_user_raw),
        prune_ok_operations_days=args.prune_ok_operations_days,
    )
    print(json.dumps(item, ensure_ascii=False, indent=2, default=str))


def _cleanup_daily_packages(config: AppConfig, store: ArchiveStore, args: argparse.Namespace) -> None:
    from tele_mess_core.maintenance import cleanup_daily_packages

    item = cleanup_daily_packages(
        store,
        config,
        retention_days=int(args.retention_days),
        cutoff_finished_at=args.cutoff_finished_at,
        dry_run=bool(args.dry_run),
    )
    print(json.dumps(item, ensure_ascii=False, indent=2, default=str))


def _cleanup_media(config: AppConfig, store: ArchiveStore, args: argparse.Namespace) -> None:
    from tele_mess_core.maintenance import cleanup_media_files

    dry_run = True if args.dry_run else (not bool(args.apply))
    item = cleanup_media_files(
        store,
        config,
        unreferenced_action=str(args.unreferenced),
        quarantine_dir=args.quarantine_dir,
        dedup_hardlinks=bool(args.dedup_hardlinks),
        dry_run=dry_run,
        allow_empty_archive=bool(getattr(args, "allow_empty_archive", False)),
    )
    print(json.dumps(item, ensure_ascii=False, indent=2, default=str))


def _upgrade_db(config: AppConfig, args: argparse.Namespace) -> None:
    from tele_mess_core.maintenance import upgrade_and_compact_database

    item = upgrade_and_compact_database(
        config,
        batch_size=int(args.batch_size),
        clear_expired_raw_json=bool(args.clear_expired_raw_json),
        retention_days=args.retention_days,
        clear_plain_text_raw_json=bool(args.clear_plain_text_raw_json),
        prune_ok_operations_days=args.prune_ok_operations_days,
        vacuum_into_path=args.vacuum_into,
        replace_database=bool(args.replace),
    )
    store = ArchiveStore(config.storage.database)
    try:
        store.initialize()
        _sync_configured_accounts(store, config)
    finally:
        store.close()
    print(json.dumps(item, ensure_ascii=False, indent=2, default=str))


def _raw_json_cleanup_schedule(config: AppConfig, args: argparse.Namespace) -> None:
    from tele_mess_core.maintenance import install_raw_json_cleanup_timer, remove_raw_json_cleanup_timer

    if args.raw_json_cleanup_schedule_command == "install":
        item = install_raw_json_cleanup_timer(
            config,
            retention_days=args.retention_days,
            on_calendar=args.on_calendar,
            cli_path=args.cli_path,
            vacuum=bool(args.vacuum),
            activate=bool(args.activate_systemd),
        )
    else:
        item = remove_raw_json_cleanup_timer(config, activate=bool(args.activate_systemd))
    print(json.dumps(item, ensure_ascii=False, indent=2, default=str))


def _daily_scope_from_args(args: argparse.Namespace) -> dict[str, object]:
    scope: dict[str, object] = {}
    if getattr(args, "account_id", None):
        scope["account_id"] = args.account_id
    if getattr(args, "origin_id", None) is not None:
        scope["origin_id"] = args.origin_id
    if getattr(args, "topic_id", None) is not None:
        scope["topic_id"] = args.topic_id
    if getattr(args, "tags", None):
        scope["tags"] = args.tags
    if getattr(args, "tag_group", None):
        scope["tag_groups"] = args.tag_group
    return scope


def _import_ndjson(store: ArchiveStore, path: Path, chat_id: int, account_id: str) -> None:
    now = utc_now_iso()
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            raw = json.loads(line)
            message_id = int(raw["id"])
            record = MessageRecord(
                source=SOURCE_TELEGRAM,
                account_id=account_id,
                chat_id=chat_id,
                message_id=message_id,
                sender_id=raw.get("sender_id"),
                sent_at=raw.get("date") or now,
                ingested_at=now,
                text=raw.get("text"),
                reply_to_message_id=raw.get("reply_to"),
                raw_json=json.dumps(raw, ensure_ascii=False, default=str),
            )
            store.upsert_message(record, event_type="import")


if __name__ == "__main__":
    raise SystemExit(main())
