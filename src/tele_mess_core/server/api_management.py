from __future__ import annotations

import asyncio
import threading
from http import HTTPStatus
from pathlib import Path
from typing import TYPE_CHECKING, Any

from tele_mess_core.archive import ArchiveStore
from tele_mess_core.models import (
    AccountAuthRecord,
    AccountRecord,
    BackupPolicyRecord,
    OriginRecord,
    ParticipantRecord,
    SOURCE_TELEGRAM,
    utc_now_iso,
)
from tele_mess_core.server.api_presenters import _optional_int_value
from tele_mess_core.telegram.runtime import TelegramOperationError

if TYPE_CHECKING:
    from tele_mess_core.config import AppConfig, TelegramAccountConfig
    from tele_mess_core.daily_jobs import DailyJobWorker
    from tele_mess_core.telegram.manager import TelegramRuntimeManager


from tele_mess_core.server.api import (
    ApiError as _api_error,
    _account_config,
    _find_account,
    _find_origin,
    _find_participant,
    _find_policy,
    _normalized_session_dir,
    _optional_payload_int,
    _optional_payload_str,
    _payload_bool,
    _payload_int,
    _public_raw_json,
    _required_int,
    _required_str,
    _source,
)

_ACCOUNT_MUTATION_LOCKS_GUARD = threading.Lock()
_ACCOUNT_MUTATION_LOCKS: dict[tuple[str, str, str], threading.RLock] = {}


def _account_mutation_lock(store: ArchiveStore, source: str, account_id: str) -> threading.RLock:
    key = (str(store.database_path.resolve()), source, account_id)
    with _ACCOUNT_MUTATION_LOCKS_GUARD:
        lock = _ACCOUNT_MUTATION_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _ACCOUNT_MUTATION_LOCKS[key] = lock
        return lock


def _create_management_account(
    config: "AppConfig | None",
    store: ArchiveStore,
    payload: dict[str, Any],
    telegram_runtime: "TelegramRuntimeManager | None" = None,
) -> dict[str, Any]:
    source = _source(payload)
    account_id = _required_str(payload, "account_id")
    display_name = str(payload.get("display_name") or account_id)
    now = utc_now_iso()
    raw = _public_raw_json(payload, hidden={"api_hash", "password", "code"})
    session_dir = _normalized_session_dir(config, _optional_payload_str(payload, "session_dir"))
    with _account_mutation_lock(store, source, account_id):
        store.upsert_account(
            AccountRecord(
                source=source,
                account_id=account_id,
                display_name=display_name,
                kind=str(payload.get("kind") or "telegram"),
                updated_at=now,
                raw_json=raw,
            )
        )
        store.upsert_account_auth(
            AccountAuthRecord(
                source=source,
                account_id=account_id,
                auth_state=str(payload.get("auth_state") or "pending_auth"),
                phone=_optional_payload_str(payload, "phone"),
                session_name=_optional_payload_str(payload, "session_name") or account_id,
                session_dir=session_dir,
                updated_at=now,
                raw_json=raw,
            )
        )
        if telegram_runtime is not None and source == SOURCE_TELEGRAM:
            telegram_runtime.bump_auth_state_epoch(account_id)
        item = _find_account(store, source, account_id)
        if telegram_runtime is not None and source == SOURCE_TELEGRAM:
            telegram_runtime.register_account(_account_config(config, store, account_id))
        return item


def _update_account_auth(
    config: "AppConfig | None",
    store: ArchiveStore,
    payload: dict[str, Any],
    *,
    partial: bool = False,
    telegram_runtime: "TelegramRuntimeManager | None" = None,
) -> dict[str, Any]:
    source = _source(payload)
    account_id = _required_str(payload, "account_id")
    with _account_mutation_lock(store, source, account_id):
        existing = store.get_management_account(source, account_id) if partial else None
        now = utc_now_iso()
        auth_state = str(
            payload.get("auth_state")
            or payload.get("status")
            or (existing or {}).get("auth_state")
            or "pending_auth"
        )
        phone = (
            (existing or {}).get("phone")
            if partial and "phone" not in payload
            else _optional_payload_str(payload, "phone")
        )
        session_name = (
            (existing or {}).get("session_name")
            if partial and "session_name" not in payload
            else _optional_payload_str(payload, "session_name")
        )
        session_dir = (
            (existing or {}).get("session_dir")
            if partial and "session_dir" not in payload
            else _normalized_session_dir(config, _optional_payload_str(payload, "session_dir"))
        )
        last_error = (
            (existing or {}).get("last_error")
            if partial and "last_error" not in payload
            else _optional_payload_str(payload, "last_error")
        )
        store.upsert_account_auth(
            AccountAuthRecord(
                source=source,
                account_id=account_id,
                auth_state=auth_state,
                phone=phone,
                session_name=session_name,
                session_dir=session_dir,
                last_error=last_error,
                updated_at=now,
                raw_json=_public_raw_json(payload, hidden={"api_hash", "password", "code"}),
            )
        )
        if telegram_runtime is not None and source == SOURCE_TELEGRAM:
            telegram_runtime.bump_auth_state_epoch(account_id)
        return _find_account(store, source, account_id)


def _delete_management_account(
    store: ArchiveStore,
    payload: dict[str, Any],
    telegram_runtime: "TelegramRuntimeManager | None" = None,
) -> dict[str, Any]:
    source = _source(payload)
    account_id = _required_str(payload, "account_id")
    with _account_mutation_lock(store, source, account_id):
        deletion_token: str | None = None
        if telegram_runtime is not None and source == SOURCE_TELEGRAM:
            deletion_token = telegram_runtime.begin_account_deletion(account_id)
        try:
            if telegram_runtime is not None and source == SOURCE_TELEGRAM:
                telegram_runtime.unregister_account(account_id)
            deleted_rows = store.delete_management_account(source, account_id)
        finally:
            if telegram_runtime is not None and source == SOURCE_TELEGRAM and deletion_token is not None:
                telegram_runtime.end_account_deletion(account_id, deletion_token)
        if telegram_runtime is not None and source == SOURCE_TELEGRAM:
            telegram_runtime.trigger_media_cleanup()
        return {"source": source, "account_id": account_id, "deleted_rows": deleted_rows}


def _create_origin(store: ArchiveStore, payload: dict[str, Any]) -> dict[str, Any]:
    source = _source(payload)
    account_id = _required_str(payload, "account_id")
    origin_id = _required_int(payload, "origin_id")
    topic_id = _payload_int(payload, "topic_id", 0)
    store.upsert_origin(
        OriginRecord(
            source=source,
            account_id=account_id,
            origin_id=origin_id,
            topic_id=topic_id,
            origin_type=_required_str(payload, "origin_type"),
            parent_origin_id=_optional_payload_int(payload, "parent_origin_id"),
            title=_optional_payload_str(payload, "title"),
            username=_optional_payload_str(payload, "username"),
            is_forum=_payload_bool(payload, "is_forum", False),
            important=_payload_bool(payload, "important", False),
            last_message_at=_optional_payload_str(payload, "last_message_at"),
            updated_at=utc_now_iso(),
            raw_json=_public_raw_json(payload),
        )
    )
    return _find_origin(store, source, account_id, origin_id, topic_id)


def _set_origin_important(store: ArchiveStore, payload: dict[str, Any]) -> dict[str, Any]:
    source = _source(payload)
    account_id = _required_str(payload, "account_id")
    origin_id = _required_int(payload, "origin_id")
    topic_id = _payload_int(payload, "topic_id", 0)
    important = _payload_bool(payload, "important", True)
    changed = store.set_origin_important(source, account_id, origin_id, topic_id, important)
    if changed == 0:
        raise ValueError("origin was not found")
    return _find_origin(store, source, account_id, origin_id, topic_id)


def _delete_origin(store: ArchiveStore, payload: dict[str, Any]) -> dict[str, Any]:
    source = _source(payload)
    account_id = _required_str(payload, "account_id")
    origin_id = _required_int(payload, "origin_id")
    topic_id = _payload_int(payload, "topic_id", 0)
    deleted_rows = store.delete_origin(source, account_id, origin_id, topic_id)
    return {
        "source": source,
        "account_id": account_id,
        "origin_id": origin_id,
        "topic_id": topic_id,
        "deleted_rows": deleted_rows,
    }


def _archive_origin(store: ArchiveStore, payload: dict[str, Any]) -> dict[str, Any]:
    source = _source(payload)
    account_id = _required_str(payload, "account_id")
    origin_id = _required_int(payload, "origin_id")
    topic_id = _payload_int(payload, "topic_id", 0)
    archived = _payload_bool(payload, "archived", True)
    changed_rows = store.archive_origin(source, account_id, origin_id, topic_id, archived)
    return {
        "source": source,
        "account_id": account_id,
        "origin_id": origin_id,
        "topic_id": topic_id,
        "archived": archived,
        "changed_rows": changed_rows,
    }


def _set_backup_policy(
    store: ArchiveStore,
    payload: dict[str, Any],
    telegram_runtime: "TelegramRuntimeManager | None" = None,
    *,
    partial: bool = False,
) -> dict[str, Any]:
    source = _source(payload)
    account_id = _required_str(payload, "account_id")
    origin_id = _required_int(payload, "origin_id")
    topic_id = _payload_int(payload, "topic_id", 0)
    existing_policy = store.get_backup_policy(source, account_id, origin_id, topic_id)

    def policy_bool(key: str, default: bool) -> bool:
        if partial and existing_policy is not None and key not in payload:
            return bool(existing_policy.get(key))
        return _payload_bool(payload, key, default)

    tags = (
        existing_policy.get("tags")
        if partial and existing_policy is not None and "tags" not in payload
        else _optional_payload_str(payload, "tags")
    )
    store.set_backup_policy(
        BackupPolicyRecord(
            source=source,
            account_id=account_id,
            origin_id=origin_id,
            topic_id=topic_id,
            enabled=policy_bool("enabled", False),
            capture_text=policy_bool("capture_text", True),
            capture_media_metadata=policy_bool("capture_media_metadata", True),
            download_media=policy_bool("download_media", False),
            download_stickers=policy_bool(
                "download_stickers",
                bool(existing_policy and existing_policy.get("download_stickers")),
            ),
            tags=tags,
            updated_at=utc_now_iso(),
        )
    )
    item = _find_policy(store, source, account_id, origin_id, topic_id)
    if telegram_runtime is not None and source == SOURCE_TELEGRAM:
        telegram_runtime.notify(account_id, "refresh_capture")
    return item


def _delete_backup_policy(store: ArchiveStore, payload: dict[str, Any]) -> dict[str, Any]:
    source = _source(payload)
    account_id = _required_str(payload, "account_id")
    origin_id = _required_int(payload, "origin_id")
    topic_id = _payload_int(payload, "topic_id", 0)
    deleted_rows = store.delete_backup_policy(source, account_id, origin_id, topic_id)
    return {
        "source": source,
        "account_id": account_id,
        "origin_id": origin_id,
        "topic_id": topic_id,
        "deleted_rows": deleted_rows,
    }


def _create_participant(store: ArchiveStore, payload: dict[str, Any]) -> dict[str, Any]:
    source = _source(payload)
    account_id = _required_str(payload, "account_id")
    origin_id = _required_int(payload, "origin_id")
    user_id = _required_int(payload, "user_id")
    store.upsert_participant(
        ParticipantRecord(
            source=source,
            account_id=account_id,
            origin_id=origin_id,
            user_id=user_id,
            username=_optional_payload_str(payload, "username"),
            display_name=_optional_payload_str(payload, "display_name"),
            is_bot=_payload_bool(payload, "is_bot", False),
            role=_optional_payload_str(payload, "role"),
            last_seen_at=_optional_payload_str(payload, "last_seen_at"),
            updated_at=utc_now_iso(),
            raw_json=_public_raw_json(payload),
        )
    )
    return _find_participant(store, source, account_id, origin_id, user_id)


def _delete_participant(store: ArchiveStore, payload: dict[str, Any]) -> dict[str, Any]:
    source = _source(payload)
    account_id = _required_str(payload, "account_id")
    origin_id = _required_int(payload, "origin_id")
    user_id = _required_int(payload, "user_id")
    deleted_rows = store.delete_participant(source, account_id, origin_id, user_id)
    return {
        "source": source,
        "account_id": account_id,
        "origin_id": origin_id,
        "user_id": user_id,
        "deleted_rows": deleted_rows,
    }


def _telegram_account_id(payload: dict[str, Any]) -> str:
    source = _source(payload)
    if source != SOURCE_TELEGRAM:
        raise ValueError(f"Telegram operations do not support source: {source}")
    return _required_str(payload, "account_id")


def _require_telegram_runtime(
    telegram_runtime: "TelegramRuntimeManager | None",
) -> "TelegramRuntimeManager":
    if telegram_runtime is None:
        raise ValueError("Telegram runtime is required for live Telegram management actions")
    return telegram_runtime


def _auth_status(
    payload: dict[str, Any],
    telegram_runtime: "TelegramRuntimeManager | None" = None,
) -> dict[str, Any]:
    account_id = _telegram_account_id(payload)
    return _require_telegram_runtime(telegram_runtime).call(account_id, "auth_status")


def _request_auth_code(
    payload: dict[str, Any],
    telegram_runtime: "TelegramRuntimeManager | None" = None,
) -> dict[str, Any]:
    account_id = _telegram_account_id(payload)
    phone = _required_str(payload, "phone")
    return _require_telegram_runtime(telegram_runtime).call(account_id, "request_code", phone=phone)


def _submit_auth_code(
    payload: dict[str, Any],
    telegram_runtime: "TelegramRuntimeManager | None" = None,
) -> dict[str, Any]:
    account_id = _telegram_account_id(payload)
    phone = _required_str(payload, "phone")
    code = _required_str(payload, "code")
    password = _optional_payload_str(payload, "password")
    return _require_telegram_runtime(telegram_runtime).call(
        account_id,
        "submit_code",
        phone=phone,
        code=code,
        password=password,
    )


def _discover_origins(
    payload: dict[str, Any],
    telegram_runtime: "TelegramRuntimeManager | None" = None,
) -> dict[str, Any]:
    account_id = _telegram_account_id(payload)
    include_topics = _payload_bool(payload, "include_topics", True)
    include_private = _payload_bool(payload, "include_private", False)
    topic_limit = _payload_int(payload, "topic_limit", 100)
    return _require_telegram_runtime(telegram_runtime).call(
        account_id,
        "discover_origins",
        include_topics=include_topics,
        topic_limit=topic_limit,
        include_private=include_private,
    )


def _refresh_participants(
    payload: dict[str, Any],
    telegram_runtime: "TelegramRuntimeManager | None" = None,
) -> dict[str, Any]:
    account_id = _telegram_account_id(payload)
    origin_id = _required_int(payload, "origin_id")
    limit = _payload_int(payload, "limit", 500)
    return _require_telegram_runtime(telegram_runtime).call(
        account_id,
        "refresh_participants",
        origin_id=origin_id,
        limit=limit,
    )


def _update_daily_package_schedule(
    config: "AppConfig | None",
    store: ArchiveStore,
    payload: dict[str, Any],
) -> dict[str, Any]:
    if config is None:
        raise ValueError("Server config is required for daily package scheduling")
    from tele_mess_core.daily import update_daily_package_schedule, update_daily_summary_delivery

    if "delivery" in payload:
        update_daily_summary_delivery(store, config, dict(payload.get("delivery") or {}))
    schedule_payload = {key: value for key, value in payload.items() if key != "delivery"}
    update_daily_package_schedule(store, config, schedule_payload)
    return _daily_package_schedule_item(config, store)


def _daily_package_schedule_item(
    config: "AppConfig | None",
    store: ArchiveStore,
) -> dict[str, Any]:
    item = store.get_daily_package_schedule()
    if config is not None:
        item["delivery"] = _daily_summary_delivery(config, store)
    return item


def _daily_summary_delivery(
    config: "AppConfig | None",
    store: ArchiveStore,
) -> dict[str, Any]:
    if config is None:
        raise ValueError("Server config is required for daily summary delivery")
    from tele_mess_core.daily import daily_summary_delivery_state

    return daily_summary_delivery_state(store, config)


def _update_daily_summary_delivery(
    config: "AppConfig | None",
    store: ArchiveStore,
    payload: dict[str, Any],
) -> dict[str, Any]:
    if config is None:
        raise ValueError("Server config is required for daily summary delivery")
    from tele_mess_core.daily import update_daily_summary_delivery

    return update_daily_summary_delivery(store, config, payload)


def _create_daily_package(
    config: "AppConfig | None",
    store: ArchiveStore,
    payload: dict[str, Any],
) -> dict[str, Any]:
    if config is None:
        raise ValueError("Server config is required for daily package runs")
    from tele_mess_core.daily import build_daily_package

    scope = _daily_scope(payload)
    return build_daily_package(
        store,
        config,
        run_date=_optional_payload_str(payload, "date"),
        timezone_name=_optional_payload_str(payload, "timezone"),
        scope=scope,
    )


def _create_daily_summary(
    config: "AppConfig | None",
    store: ArchiveStore,
    payload: dict[str, Any],
    daily_worker: "DailyJobWorker | None" = None,
) -> dict[str, Any]:
    job = _create_daily_summary_job(config, store, payload, daily_worker)
    if _payload_bool(payload, "background", True):
        return job
    from tele_mess_core.daily_jobs import wait_for_daily_summary_job

    timeout = max(300, config.daily.ai.timeout_seconds * 20) if config is not None else 300
    terminal = wait_for_daily_summary_job(store, str(job["job_id"]), timeout=timeout)
    if terminal.get("summary_run_id"):
        summary = store.get_daily_summary_run(str(terminal["summary_run_id"]))
        if summary is not None:
            return summary
    return terminal


def _create_daily_summary_job(
    config: "AppConfig | None",
    store: ArchiveStore,
    payload: dict[str, Any],
    daily_worker: "DailyJobWorker | None" = None,
) -> dict[str, Any]:
    if config is None:
        raise ValueError("Server config is required for daily summary jobs")
    scope = _daily_scope(payload)
    if daily_worker is not None:
        return daily_worker.enqueue(
            package_run_id=_optional_payload_str(payload, "package_run_id"),
            run_date=_optional_payload_str(payload, "date"),
            timezone_name=_optional_payload_str(payload, "timezone"),
            scope=scope,
            force=_payload_bool(payload, "force", False),
        )
    from tele_mess_core.daily_jobs import enqueue_daily_summary_job

    return enqueue_daily_summary_job(
        store,
        config,
        package_run_id=_optional_payload_str(payload, "package_run_id"),
        run_date=_optional_payload_str(payload, "date"),
        timezone_name=_optional_payload_str(payload, "timezone"),
        scope=scope,
        force=_payload_bool(payload, "force", False),
    )


def _cancel_daily_summary_job(
    store: ArchiveStore,
    payload: dict[str, Any],
    daily_worker: "DailyJobWorker | None" = None,
) -> dict[str, Any]:
    job_id = _required_str(payload, "job_id")
    if daily_worker is not None:
        return daily_worker.cancel(job_id)
    item = store.request_daily_summary_job_cancel(job_id)
    if item is None:
        raise ValueError("Unknown daily summary job")
    return item


def _daily_scope(payload: dict[str, Any]) -> dict[str, Any]:
    raw_scope = payload.get("scope") or {}
    if not isinstance(raw_scope, dict):
        raise ValueError("scope must be an object")
    scope = dict(raw_scope)
    for key in ("account_id", "origin_id", "topic_id", "tags", "tag_groups"):
        if key in payload and payload[key] not in (None, ""):
            scope[key] = payload[key]
    return scope
