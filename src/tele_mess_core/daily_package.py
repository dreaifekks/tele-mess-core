from __future__ import annotations

import json
import mimetypes
import re
from datetime import date as date_type
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Callable
from zoneinfo import ZoneInfo

from tele_mess_core.archive import ArchiveStore
from tele_mess_core.config import AppConfig
from tele_mess_core.daily_types import (
    DailyJobCancelled,
    DailyJobInterrupted,
    DailyJobLeaseLost,
    TagGroup,
    _daily_output_dir,
    _local_iso,
    _new_run_id,
    _normalized_tag_set,
    _origin_file_stem,
    _resolve_package_date,
    _slug,
    _write_json,
    _zoneinfo,
    assign_origins_to_effective_tag_groups,
    assign_origins_to_tag_groups,
    normalize_tag,
    parse_tag_groups,
    parse_tags,
)
from tele_mess_core.media import classify_media_type
from tele_mess_core.models import (
    DEFAULT_TIMEZONE,
    DailyPackageRunRecord,
    SOURCE_TELEGRAM,
    utc_now_iso,
)


def build_daily_package(
    store: ArchiveStore,
    config: AppConfig,
    *,
    run_date: str | None = None,
    timezone_name: str | None = None,
    scope: dict[str, Any] | None = None,
    run_id: str | None = None,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    cancel_check: Callable[[], None] | None = None,
    job_owner: tuple[str, str, int] | None = None,
) -> dict[str, Any]:
    scope = dict(scope or {})
    timezone_name = timezone_name or str(scope.get("timezone") or DEFAULT_TIMEZONE)
    tz = _zoneinfo(timezone_name)
    package_date = _resolve_package_date(run_date or scope.get("date"), tz)
    window_start_local = datetime.combine(package_date, time.min, tzinfo=tz)
    window_end_local = window_start_local + timedelta(days=1)
    window_start_utc = window_start_local.astimezone(timezone.utc)
    window_end_utc = window_end_local.astimezone(timezone.utc)
    run_id = run_id or _new_run_id("pkg")
    output_base = _daily_output_dir(config) / package_date.isoformat() / run_id
    output_root = output_base / f"attempt-{job_owner[2]}" if job_owner is not None else output_base
    package_json_path = output_root / "package.json"
    package_md_path = output_root / "package.md"
    scope_json = json.dumps(scope, ensure_ascii=False, sort_keys=True)
    progress_state: dict[str, Any] = {"current": 0, "total": 0, "label": "starting"}

    def persist_package_run(record: DailyPackageRunRecord) -> dict[str, Any]:
        if job_owner is None:
            return store.upsert_daily_package_run(record)
        persisted = store.upsert_daily_package_run_for_job(
            record,
            job_id=job_owner[0],
            worker_id=job_owner[1],
            attempt=job_owner[2],
        )
        if persisted is None:
            if record.status == "completed" and store.daily_summary_job_cancel_requested(job_owner[0]):
                raise DailyJobCancelled("canceled")
            raise DailyJobLeaseLost(f"lost lease for job {job_owner[0]}")
        return persisted

    def run_record(
        status: str,
        progress: dict[str, Any],
        *,
        totals: dict[str, int] | None = None,
        error: str | None = None,
    ) -> DailyPackageRunRecord:
        counts = totals or {}
        return DailyPackageRunRecord(
            run_id=run_id,
            status=status,
            date=package_date.isoformat(),
            timezone=timezone_name,
            scope_json=scope_json,
            output_dir=str(output_root),
            package_json_path=str(package_json_path),
            package_md_path=str(package_md_path),
            origin_count=counts.get("origin_count", 0),
            message_count=counts.get("message_count", 0),
            media_count=counts.get("media_count", 0),
            important_origin_count=counts.get("important_origin_count", 0),
            progress_total=int(progress.get("total") or 0),
            progress_current=int(progress.get("current") or 0),
            progress_label=str(progress["label"]),
            progress_json=json.dumps(progress, ensure_ascii=False, sort_keys=True),
            error=error,
            finished_at=None if status == "running" else utc_now_iso(),
        )

    def update_progress(
        current: int,
        total: int,
        label: str,
        extra: dict[str, Any] | None = None,
    ) -> None:
        if cancel_check:
            cancel_check()
        progress_state.clear()
        progress_state.update({"stage": "package", "current": current, "total": total, "label": label, **(extra or {})})
        persist_package_run(run_record("running", progress_state))
        if progress_callback:
            progress_callback(dict(progress_state))

    update_progress(0, 0, "selecting origins")
    try:
        output_root.mkdir(parents=True, exist_ok=True)
        (output_root / "important-origins").mkdir(exist_ok=True)
        (output_root / "point-origins").mkdir(exist_ok=True)
        (output_root / "analysis").mkdir(exist_ok=True)

        selected_origins = [
            origin
            for origin in _select_package_origins(store, scope)
            if _origin_has_messages(store, origin, window_start_utc, window_end_utc)
        ]
        if cancel_check:
            cancel_check()
        important_origins = [origin for origin in selected_origins if origin.get("important")]
        normal_origins = [origin for origin in selected_origins if not origin.get("important")]
        packaged_origins: dict[tuple[str, str, int, int], dict[str, Any]] = {}

        def package_selected_origin(origin: dict[str, Any]) -> dict[str, Any]:
            key = _origin_identity(origin)
            payload = packaged_origins.get(key)
            if payload is None:
                payload = _package_origin(store, origin, window_start_utc, window_end_utc, tz)
                packaged_origins[key] = payload
            return payload

        tag_groups = parse_tag_groups(scope.get("tag_groups"))
        grouped = (
            assign_origins_to_tag_groups(normal_origins, tag_groups)
            if tag_groups
            else assign_origins_to_effective_tag_groups(normal_origins)
        )
        package_units = len(grouped["groups"]) + len(important_origins) + len(grouped["unmatched"])
        package_current = 0
        update_progress(
            package_current,
            package_units,
            "packaging",
            {
                "normal_group_count": len(grouped["groups"]),
                "important_origin_count": len(important_origins),
                "selected_origin_count": len(selected_origins),
                "unmatched_origin_count": len(grouped["unmatched"]),
            },
        )

        group_packages = []
        totals = {"origin_count": 0, "message_count": 0, "media_count": 0, "important_origin_count": len(important_origins)}
        for group in grouped["groups"]:
            update_progress(
                package_current,
                package_units,
                f"packaging group {group['name']}",
                {"current_group": group["name"], "unit_type": "normal_group"},
            )
            if cancel_check:
                cancel_check()
            origin_packages = [
                package_selected_origin(origin)
                for origin in group["origins"]
            ]
            group_payload = {
                "name": group["name"],
                "tags": group["tags"],
                "origin_count": len(origin_packages),
                "message_count": sum(item["package_meta"]["message_count"] for item in origin_packages),
                "media_count": sum(item["package_meta"]["media_count"] for item in origin_packages),
                "origins": origin_packages,
            }
            group_packages.append(group_payload)
            totals["origin_count"] += len(origin_packages)
            totals["message_count"] += group_payload["message_count"]
            totals["media_count"] += group_payload["media_count"]
            package_current += 1
            update_progress(
                package_current,
                package_units,
                f"packaged group {group['name']}",
                {"current_group": group["name"], "unit_type": "normal_group"},
            )

        important_packages = []
        for origin in important_origins:
            origin_label = _origin_ref({"origin": origin})
            update_progress(
                package_current,
                package_units,
                f"packaging important {origin_label}",
                {"current_origin": origin_label, "unit_type": "important_origin"},
            )
            if cancel_check:
                cancel_check()
            payload = package_selected_origin(origin)
            important_packages.append(payload)
            name = _origin_file_stem(origin)
            _write_json(output_root / "important-origins" / f"{name}.json", payload)
            (output_root / "important-origins" / f"{name}.md").write_text(_origin_markdown(payload), encoding="utf-8")
            totals["origin_count"] += 1
            totals["message_count"] += payload["package_meta"]["message_count"]
            totals["media_count"] += payload["package_meta"]["media_count"]
            package_current += 1
            update_progress(
                package_current,
                package_units,
                f"packaged important {origin_label}",
                {"current_origin": origin_label, "unit_type": "important_origin"},
            )

        for origin in grouped["unmatched"]:
            origin_label = _origin_ref({"origin": origin})
            update_progress(
                package_current,
                package_units,
                f"packaging point-only {origin_label}",
                {"current_origin": origin_label, "unit_type": "point_origin"},
            )
            package_selected_origin(origin)
            package_current += 1
            update_progress(
                package_current,
                package_units,
                f"packaged point-only {origin_label}",
                {"current_origin": origin_label, "unit_type": "point_origin"},
            )

        point_packages = _canonicalize_point_origin_packages(
            [package_selected_origin(origin) for origin in selected_origins]
        )
        for point_payload in point_packages:
            point_origin = point_payload.get("origin") or {}
            name = _origin_file_stem(point_origin)
            _write_json(output_root / "point-origins" / f"{name}.json", point_payload)
            (output_root / "point-origins" / f"{name}.md").write_text(
                _origin_markdown(point_payload),
                encoding="utf-8",
            )
        point_message_count = sum(len(item.get("messages") or []) for item in point_packages)
        point_media_count = sum(
            int((item.get("package_meta") or {}).get("media_count") or 0)
            for item in point_packages
        )
        totals = {
            **totals,
            "analysis_origin_count": totals["origin_count"],
            "analysis_message_count": totals["message_count"],
            "analysis_media_count": totals["media_count"],
            "origin_count": len(point_packages),
            "message_count": point_message_count,
            "media_count": point_media_count,
        }

        package_payload = {
            "run_id": run_id,
            "generated_at": utc_now_iso(),
            "date": package_date.isoformat(),
            "timezone": timezone_name,
            "window_start": window_start_utc.isoformat(),
            "window_end": window_end_utc.isoformat(),
            "window_start_local": window_start_local.isoformat(),
            "window_end_local": window_end_local.isoformat(),
            "scope": scope,
            "tag_groups": [
                {"name": group.name, "tags": list(group.tags), "normalized_tags": sorted(group.normalized_tags)}
                for group in tag_groups
            ],
            "auto_tag_groups": not bool(tag_groups),
            "normal_groups": group_packages,
            "important_origins": important_packages,
            "point_origins": point_packages,
            "unmatched_origins": [_origin_summary(origin) for origin in grouped["unmatched"]],
            "stats": {
                **totals,
                "point_origin_count": len(point_packages),
                "point_message_count": point_message_count,
            },
        }
        _write_json(package_json_path, package_payload)
        package_md_path.write_text(_package_markdown(package_payload), encoding="utf-8")

        return persist_package_run(
            run_record(
                "completed",
                {
                    "stage": "package",
                    "current": package_units,
                    "total": package_units,
                    "label": "completed",
                    "normal_group_count": len(grouped["groups"]),
                    "important_origin_count": len(important_origins),
                    "selected_origin_count": len(selected_origins),
                    "unmatched_origin_count": len(grouped["unmatched"]),
                    "point_origin_count": len(point_packages),
                    "point_message_count": point_message_count,
                },
                totals=totals,
            )
        )
    except DailyJobInterrupted:
        raise
    except DailyJobCancelled as exc:
        error = str(exc) or "canceled"
        return persist_package_run(
            run_record("canceled", {**progress_state, "label": "canceled", "error": error}, error=error)
        )
    except Exception as exc:
        return persist_package_run(
            run_record("failed", {**progress_state, "label": "failed", "error": str(exc)}, error=str(exc))
        )

def _select_package_origins(store: ArchiveStore, scope: dict[str, Any]) -> list[dict[str, Any]]:
    account_id = scope.get("account_id")
    scoped_account = str(account_id) if account_id else None
    all_origins = list(store.list_origins(account_id=scoped_account, include_archived=True))
    known_origin_keys = {_origin_identity(origin) for origin in all_origins}
    parent_lookup = {
        _parent_lookup_key(origin): origin
        for origin in all_origins
        if int(origin.get("topic_id") or 0) == 0
    }
    excluded_topics_by_parent: dict[tuple[str, str, int], set[int]] = {}
    for origin in all_origins:
        if origin.get("source") != SOURCE_TELEGRAM:
            continue
        tid = int(origin.get("topic_id") or 0)
        if tid == 0:
            continue
        pkey = _parent_lookup_key(origin)
        effective_policy = origin.get("effective_backup_policy") or {}
        if not effective_policy.get("enabled"):
            excluded_topics_by_parent.setdefault(pkey, set()).add(tid)
        elif origin.get("backup_policy") is not None or bool(origin.get("important")):
            excluded_topics_by_parent.setdefault(pkey, set()).add(tid)
    for policy in store.list_backup_policies(account_id=scoped_account):
        if policy.get("source") != SOURCE_TELEGRAM:
            continue
        tid = int(policy.get("topic_id") or 0)
        if tid == 0:
            continue
        src = str(policy.get("source") or SOURCE_TELEGRAM)
        acc = str(policy.get("account_id") or "")
        oid = int(policy.get("origin_id") or 0)
        pkey = (src, acc, oid)
        effective_policy, policy_source = store.resolve_effective_backup_policy_with_source(
            src,
            acc,
            oid,
            topic_id=tid,
        )
        # Every explicit topic policy (whether disabled or independently enabled) owns that topic_id
        # and must be excluded from the parent forum's catch-all message bucket.
        excluded_topics_by_parent.setdefault(pkey, set()).add(tid)
        identity = (src, acc, oid, tid)
        if identity not in known_origin_keys and effective_policy.get("enabled"):
            known_origin_keys.add(identity)
            raw_policy = {
                "enabled": bool(policy.get("enabled")),
                "capture_text": bool(policy.get("capture_text", True)),
                "capture_media_metadata": bool(policy.get("capture_media_metadata", True)),
                "download_media": bool(policy.get("download_media", False)),
                "download_stickers": bool(policy.get("download_stickers", False)),
                "tags": policy.get("tags"),
                "updated_at": policy.get("updated_at"),
            }
            all_origins.append(
                {
                    "source": src,
                    "account_id": acc,
                    "origin_id": oid,
                    "topic_id": tid,
                    "origin_type": "topic",
                    "parent_origin_id": oid,
                    "title": f"Topic {tid}",
                    "username": None,
                    "is_forum": False,
                    "important": False,
                    "archived_at": None,
                    "last_message_at": None,
                    "backup_policy": raw_policy,
                    "effective_backup_policy": effective_policy,
                    "policy_source": policy_source,
                }
            )

    selected: list[dict[str, Any]] = []
    required_tags = {normalize_tag(tag) for tag in parse_tags(scope.get("tags"))}
    origin_id = scope.get("origin_id")
    topic_id = scope.get("topic_id")
    explicit_topic_filter = topic_id not in (None, "")
    for origin in all_origins:
        effective_policy = origin.get("effective_backup_policy") or {}
        if not effective_policy.get("enabled"):
            continue
        if origin.get("source") != SOURCE_TELEGRAM:
            continue
        if origin_id not in (None, "") and int(origin["origin_id"]) != int(origin_id):
            continue
        tid = int(origin.get("topic_id") or 0)
        if explicit_topic_filter and tid != int(topic_id):
            continue
        raw_policy = origin.get("backup_policy")
        if tid != 0 and raw_policy is None and not bool(origin.get("important")) and not explicit_topic_filter:
            # Purely inherited normal topics stay rolled up under their active parent forum package
            # unless the caller explicitly scopes to that topic_id.
            parent = parent_lookup.get(_parent_lookup_key(origin))
            if parent is not None and (parent.get("effective_backup_policy") or {}).get("enabled"):
                continue
        local_tags = parse_tags((raw_policy or {}).get("tags"))
        tags = parse_tags(effective_policy.get("tags")) if raw_policy is None else local_tags
        topic_grouping = "origin"
        parent_tags: list[str] = []
        parent_important = False
        if tid != 0:
            parent = parent_lookup.get(_parent_lookup_key(origin))
            if parent is not None:
                parent_policy = parent.get("effective_backup_policy") or {}
            else:
                parent_policy = store.resolve_effective_backup_policy(
                    str(origin.get("source") or SOURCE_TELEGRAM),
                    str(origin.get("account_id") or ""),
                    int(origin["origin_id"]),
                    topic_id=0,
                )
            parent_tags = parse_tags(parent_policy.get("tags"))
            parent_important = bool((parent or {}).get("important"))
            local_normalized = _normalized_tag_set(local_tags)
            parent_normalized = _normalized_tag_set(parent_tags)
            topic_has_own_grouping = bool(origin.get("important")) or (
                bool(local_normalized) and local_normalized != parent_normalized
            )
            if topic_has_own_grouping:
                topic_grouping = "topic"
            else:
                tags = parent_tags
                topic_grouping = "parent"
        normalized = _normalized_tag_set(tags)
        if required_tags and not required_tags.issubset(normalized):
            continue
        item = dict(origin)
        item["tags"] = tags
        item["local_tags"] = local_tags
        if parent_tags:
            item["parent_tags"] = parent_tags
        if topic_grouping != "origin":
            item["tag_grouping"] = topic_grouping
        if parent_important and topic_grouping == "parent":
            item["important"] = True
            item["parent_important"] = True
        if tid == 0:
            excluded = excluded_topics_by_parent.get(_parent_lookup_key(origin))
            if excluded:
                item["_exclude_topic_ids"] = sorted(excluded)
        selected.append(item)
    return selected

def _parent_lookup_key(origin: dict[str, Any]) -> tuple[str, str, int]:
    return (
        str(origin.get("source") or SOURCE_TELEGRAM),
        str(origin.get("account_id") or ""),
        int(origin.get("origin_id") or 0),
    )

def _origin_identity(origin: dict[str, Any]) -> tuple[str, str, int, int]:
    return (
        str(origin.get("source") or SOURCE_TELEGRAM),
        str(origin.get("account_id") or ""),
        int(origin.get("origin_id") or 0),
        int(origin.get("topic_id") or 0),
    )

def _packaged_message_identity(message: dict[str, Any]) -> tuple[str, str, int, int]:
    return (
        str(message.get("source") or SOURCE_TELEGRAM),
        str(message.get("account_id") or ""),
        int(message.get("chat_id") or 0),
        int(message.get("message_id") or 0),
    )

def _canonicalize_point_origin_packages(
    origin_packages: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Assign each archived message to one point origin, preferring a topic over its parent."""
    topic_message_keys = {
        _packaged_message_identity(message)
        for origin_payload in origin_packages
        if int((origin_payload.get("origin") or {}).get("topic_id") or 0)
        for message in origin_payload.get("messages") or []
    }
    seen: set[tuple[str, str, int, int]] = set()
    canonical: list[dict[str, Any]] = []
    for origin_payload in origin_packages:
        origin = origin_payload.get("origin") or {}
        is_parent = int(origin.get("topic_id") or 0) == 0
        messages: list[dict[str, Any]] = []
        for message in origin_payload.get("messages") or []:
            key = _packaged_message_identity(message)
            if is_parent and key in topic_message_keys:
                continue
            if key in seen:
                continue
            seen.add(key)
            messages.append(message)
        if not messages:
            continue
        media_count = sum(len(message.get("media_files") or []) for message in messages)
        canonical.append(
            {
                **origin_payload,
                "package_meta": {
                    **(origin_payload.get("package_meta") or {}),
                    "message_count": len(messages),
                    "media_count": media_count,
                    "point_canonicalized": True,
                },
                "messages": messages,
            }
        )
    return canonical

def _origin_has_messages(
    store: ArchiveStore,
    origin: dict[str, Any],
    window_start_utc: datetime,
    window_end_utc: datetime,
) -> bool:
    return bool(
        store.list_messages_for_origin_window(
            str(origin.get("source") or SOURCE_TELEGRAM),
            str(origin["account_id"]),
            int(origin["origin_id"]),
            topic_id=int(origin.get("topic_id") or 0),
            window_start=window_start_utc.isoformat(),
            window_end=window_end_utc.isoformat(),
            limit=1,
            exclude_topic_ids=origin.get("_exclude_topic_ids"),
        )
    )

def _package_origin(
    store: ArchiveStore,
    origin: dict[str, Any],
    window_start_utc: datetime,
    window_end_utc: datetime,
    local_tz: ZoneInfo,
) -> dict[str, Any]:
    import tele_mess_core.daily as _daily_mod

    page_size = _daily_mod.PACKAGE_MESSAGE_PAGE_SIZE
    messages: list[dict[str, Any]] = []
    offset = 0
    exclude_topic_ids = origin.get("_exclude_topic_ids")
    while True:
        page = store.list_messages_for_origin_window(
            str(origin.get("source") or SOURCE_TELEGRAM),
            str(origin["account_id"]),
            int(origin["origin_id"]),
            topic_id=int(origin.get("topic_id") or 0),
            window_start=window_start_utc.isoformat(),
            window_end=window_end_utc.isoformat(),
            limit=page_size,
            offset=offset,
            exclude_topic_ids=exclude_topic_ids,
        )
        messages.extend(page)
        if len(page) < page_size:
            break
        offset += len(page)
    media_by_message = store.list_media_files_for_messages(messages)
    packaged_messages = []
    media_count = 0
    for message in messages:
        key = (
            message.get("source"),
            message.get("account_id"),
            message.get("chat_id"),
            message.get("message_id"),
        )
        media_files = [
            _package_media_file(media)
            for media in media_by_message.get(key, [])
        ]
        media_count += len(media_files)
        packaged_messages.append(_package_message(message, media_files, local_tz))
    return {
        "origin": _origin_summary(origin),
        "package_meta": {
            "message_count": len(packaged_messages),
            "media_count": media_count,
            "window_start": window_start_utc.isoformat(),
            "window_end": window_end_utc.isoformat(),
            "generated_at": utc_now_iso(),
        },
        "messages": packaged_messages,
    }

def _origin_summary(origin: dict[str, Any]) -> dict[str, Any]:
    summary = {
        "source": origin.get("source"),
        "account_id": origin.get("account_id"),
        "origin_id": origin.get("origin_id"),
        "topic_id": origin.get("topic_id") or 0,
        "origin_type": origin.get("origin_type"),
        "title": origin.get("title"),
        "username": origin.get("username"),
        "tags": parse_tags(
            origin.get("tags")
            or (origin.get("effective_backup_policy") or origin.get("backup_policy") or {}).get("tags")
        ),
        "important": bool(origin.get("important")),
        "last_message_at": origin.get("last_message_at"),
    }
    if "local_tags" in origin:
        summary["local_tags"] = parse_tags(origin.get("local_tags"))
    if "parent_tags" in origin:
        summary["parent_tags"] = parse_tags(origin.get("parent_tags"))
    if origin.get("tag_grouping"):
        summary["tag_grouping"] = origin.get("tag_grouping")
    if origin.get("parent_important"):
        summary["parent_important"] = True
    return summary

def _package_message(message: dict[str, Any], media_files: list[dict[str, Any]], local_tz: ZoneInfo) -> dict[str, Any]:
    sent_at = str(message.get("sent_at") or "")
    return {
        "source": message.get("source"),
        "account_id": message.get("account_id"),
        "chat_id": message.get("chat_id"),
        "message_id": message.get("message_id"),
        "topic_id": message.get("topic_id"),
        "speaker": message.get("sender_name") or message.get("sender_username") or message.get("sender_id"),
        "sender_id": message.get("sender_id"),
        "sender_username": message.get("sender_username"),
        "sent_at": sent_at,
        "local_sent_at": _local_iso(sent_at, local_tz),
        "text": message.get("text"),
        "has_media": bool(message.get("has_media")),
        "media_kind": message.get("media_kind"),
        "permalink": message.get("permalink"),
        "telegram_deeplink": _telegram_deeplink(message),
        "media_files": media_files,
    }

def _telegram_deeplink(message: dict[str, Any]) -> str | None:
    permalink = str(message.get("permalink") or "")
    message_id = message.get("message_id")
    if not message_id:
        return None

    match = re.match(r"^https://t\.me/c/(?P<channel>\d+)/(?P<post>\d+)(?:\?.*)?$", permalink)
    if match:
        return f"tg://privatepost?channel={match.group('channel')}&post={match.group('post')}"

    match = re.match(r"^https://t\.me/(?P<domain>[A-Za-z0-9_]+)/(?P<post>\d+)(?:\?.*)?$", permalink)
    if match:
        return f"tg://resolve?domain={match.group('domain')}&post={match.group('post')}"

    chat_id = str(message.get("chat_id") or "")
    if chat_id.startswith("-100"):
        return f"tg://privatepost?channel={chat_id[4:]}&post={message_id}"
    if chat_id.startswith("-"):
        return f"tg://privatepost?channel={chat_id[1:]}&post={message_id}"
    return None

def _package_media_file(media: dict[str, Any]) -> dict[str, Any]:
    file_path = str(media.get("file_path") or "")
    mime_type = media.get("mime_type") or mimetypes.guess_type(file_path)[0]
    return {
        "file_index": media.get("file_index"),
        "file_path": file_path,
        "media_kind": media.get("media_kind"),
        "mime_type": mime_type,
        "file_size": media.get("file_size"),
        "downloaded_at": media.get("downloaded_at"),
        "content_type": mime_type or "application/octet-stream",
    }

def _collect_image_paths(package_payload: dict[str, Any], limit: int = 20) -> list[str]:
    paths: list[str] = []
    for origin_payload in _iter_point_origin_payloads(package_payload):
        for message in origin_payload.get("messages") or []:
            for media in message.get("media_files") or []:
                file_path = str(media.get("file_path") or "")
                if _is_image_media(media) and file_path and Path(file_path).is_file():
                    paths.append(file_path)
                    if len(paths) >= limit:
                        return paths
    return paths

def _collect_media_analysis_targets(package_payload: dict[str, Any]) -> list[dict[str, Any]]:
    targets: list[dict[str, Any]] = []
    seen_paths: set[str] = set()
    for origin_payload in _iter_point_origin_payloads(package_payload):
        for message in origin_payload.get("messages") or []:
            for media in message.get("media_files") or []:
                file_path = str(media.get("file_path") or "")
                if not file_path or file_path in seen_paths:
                    continue
                seen_paths.add(file_path)
                targets.append({"origin_payload": origin_payload, "message": message, "media": media})
    return targets

def _iter_origin_payloads(package_payload: dict[str, Any]) -> list[dict[str, Any]]:
    origins: list[dict[str, Any]] = []
    for group in package_payload.get("normal_groups") or []:
        origins.extend(group.get("origins") or [])
    origins.extend(package_payload.get("important_origins") or [])
    return origins

def _iter_point_origin_payloads(package_payload: dict[str, Any]) -> list[dict[str, Any]]:
    point_origins = package_payload.get("point_origins")
    if isinstance(point_origins, list):
        return point_origins
    return _canonicalize_point_origin_packages(_iter_origin_payloads(package_payload))

def _origin_image_paths(origin_payload: dict[str, Any], limit: int | None = 20) -> list[str]:
    paths: list[str] = []
    for message in origin_payload.get("messages") or []:
        for media in message.get("media_files") or []:
            file_path = str(media.get("file_path") or "")
            if _is_image_media(media) and file_path and Path(file_path).is_file():
                paths.append(file_path)
                if limit is not None and len(paths) >= limit:
                    return paths
    return paths

def _is_image_media(media: dict[str, Any]) -> bool:
    return classify_media_type(media.get("media_kind"), media.get("mime_type"), media.get("file_path")) == "image"

def _origin_ref(origin_payload: dict[str, Any]) -> str:
    origin = origin_payload.get("origin") or {}
    return f"{origin.get('account_id')}/{origin.get('origin_id')}/{origin.get('topic_id') or 0}"

def _package_markdown(package_payload: dict[str, Any]) -> str:
    lines = [
        f"# Daily Package {package_payload['date']}",
        "",
        f"- Run: `{package_payload['run_id']}`",
        f"- Timezone: `{package_payload['timezone']}`",
        f"- Window: `{package_payload['window_start_local']}` to `{package_payload['window_end_local']}`",
        f"- Origins: {package_payload['stats']['origin_count']}",
        f"- Messages: {package_payload['stats']['message_count']}",
        f"- Media files: {package_payload['stats']['media_count']}",
        f"- Point origins: {package_payload['stats'].get('point_origin_count', 0)}",
        f"- Canonical point messages: {package_payload['stats'].get('point_message_count', 0)}",
        "",
        "## Normal Groups",
        "",
    ]
    for group in package_payload.get("normal_groups") or []:
        lines.append(f"### {group['name']}")
        lines.append(f"- Tags: {', '.join(group.get('tags') or []) or '-'}")
        lines.append(f"- Origins: {group['origin_count']}; messages: {group['message_count']}; media: {group['media_count']}")
        lines.append("")
    lines.extend(["## Important Origins", ""])
    for origin in package_payload.get("important_origins") or []:
        meta = origin["origin"]
        lines.append(f"### {meta.get('title') or meta.get('origin_id')}")
        lines.append(f"- Messages: {origin['package_meta']['message_count']}; media: {origin['package_meta']['media_count']}")
        lines.append("")
    lines.extend(["## Point Origins", ""])
    for origin in _iter_point_origin_payloads(package_payload):
        meta = origin.get("origin") or {}
        lines.append(f"### {meta.get('title') or meta.get('origin_id')}")
        lines.append(f"- Tags: {', '.join(meta.get('tags') or []) or '-'}")
        lines.append(
            f"- Messages: {origin.get('package_meta', {}).get('message_count', 0)}; "
            f"important origin: {bool(meta.get('important'))}"
        )
        lines.append("")
    return "\n".join(lines)

def _origin_markdown(origin_payload: dict[str, Any]) -> str:
    meta = origin_payload["origin"]
    lines = [
        f"## {meta.get('title') or meta.get('origin_id')}",
        "",
        f"- Origin: `{meta.get('account_id')}/{meta.get('origin_id')}/{meta.get('topic_id')}`",
        f"- Tags: {', '.join(meta.get('tags') or []) or '-'}",
        f"- Important: {meta.get('important')}",
        f"- Messages: {origin_payload['package_meta']['message_count']}",
        f"- Media: {origin_payload['package_meta']['media_count']}",
        "",
    ]
    for message in origin_payload.get("messages") or []:
        speaker = message.get("speaker") or "-"
        text = str(message.get("text") or "").replace("\n", " ")
        lines.append(f"- `{message.get('local_sent_at')}` {speaker}: {text}")
        for media in message.get("media_files") or []:
            lines.append(f"  - media `{media.get('media_kind') or media.get('mime_type')}`: `{media.get('file_path')}`")
    lines.append("")
    return "\n".join(lines)
