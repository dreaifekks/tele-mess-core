from __future__ import annotations

import json
import os
import re
import signal
import subprocess
import uuid
from dataclasses import dataclass, field
from datetime import date as date_type
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, TextIO
from zoneinfo import ZoneInfo

from tele_mess_core.config import AppConfig
from tele_mess_core.models import DEFAULT_TIMEZONE


DAILY_SYSTEMD_BASENAME = "tele-mess-core-daily-package"

MESSAGE_POINT_CHUNK_SIZE = 200

PACKAGE_MESSAGE_PAGE_SIZE = 5000

NO_IMPORTANT_DAILY_SUMMARY_MD = (
    "# Important Daily Summary\n\n_No important-origin messages were archived for this date._\n"
)

NO_POINT_DAILY_SUMMARY_MD = (
    "# Daily Message Point Summary\n\n_No message points were extracted for this date._\n"
)

class DailyJobInterrupted(RuntimeError):
    """A recoverable interruption that must be handled by the durable worker."""

class DailyJobLeaseLost(DailyJobInterrupted):
    """The durable worker no longer owns the job lease."""

class DailyJobCancelled(RuntimeError):
    pass

class AiProviderError(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        kind: str,
        provider: str,
        retryable: bool = False,
    ) -> None:
        super().__init__(message)
        self.kind = kind
        self.provider = provider
        self.retryable = retryable

@dataclass(slots=True)
class AiProviderRuntimeState:
    fallback_active: bool = False
    fallback_reason: str | None = None
    codex_limit_preflight_checked: bool = False
    providers_used: list[str] = field(default_factory=list)

    def register(self, provider: str) -> None:
        if provider and provider not in self.providers_used:
            self.providers_used.append(provider)

    def activate_fallback(self, *, reason: str) -> None:
        self.register("codex-cli")
        self.fallback_active = True
        self.fallback_reason = reason


@dataclass(frozen=True, slots=True)
class AiProviderResult:
    content: str
    provider: str
    generated_by_ai: bool = True


def _effective_provider_label(config: AppConfig, state: AiProviderRuntimeState) -> str:
    if state.fallback_active:
        return f"{config.daily.ai.provider}->openai-compatible:{config.daily.ai.fallback.model}"
    return config.daily.ai.provider


@dataclass(frozen=True, slots=True)
class TagGroup:
    name: str
    tags: tuple[str, ...]
    order: int = 0

    @property
    def normalized_tags(self) -> frozenset[str]:
        return frozenset(normalize_tag(tag) for tag in self.tags if normalize_tag(tag))

def parse_tags(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        parts = raw.split(",")
    elif isinstance(raw, list):
        parts = raw
    else:
        parts = [raw]
    tags: list[str] = []
    seen: set[str] = set()
    for item in parts:
        tag = str(item).strip()
        key = normalize_tag(tag)
        if not key or key in seen:
            continue
        seen.add(key)
        tags.append(tag)
    return tags

def normalize_tag(tag: str) -> str:
    return str(tag or "").strip().lower()

def parse_tag_groups(raw: Any) -> list[TagGroup]:
    if raw is None:
        return []
    if isinstance(raw, str):
        raw_items: list[Any] = [raw]
    elif isinstance(raw, list):
        raw_items = raw
    else:
        raise ValueError("tag_groups must be a string or list")

    groups: list[TagGroup] = []
    for index, item in enumerate(raw_items):
        if isinstance(item, str):
            tags = tuple(tag for tag in item.split() if tag.strip())
            name = " ".join(tags)
        elif isinstance(item, dict):
            tags = tuple(parse_tags(item.get("tags") or item.get("name") or ""))
            name = str(item.get("name") or " ".join(tags)).strip()
        else:
            raise ValueError("tag group entries must be strings or objects")
        if not tags:
            continue
        groups.append(TagGroup(name=name or " ".join(tags), tags=tags, order=index))
    return groups

def assign_origins_to_tag_groups(
    origins: list[dict[str, Any]],
    tag_groups: list[TagGroup],
) -> dict[str, Any]:
    if not tag_groups:
        return {
            "groups": [
                {
                    "name": "all",
                    "tags": [],
                    "origins": origins,
                }
            ]
            if origins
            else [],
            "unmatched": [],
        }

    sorted_groups = sorted(tag_groups, key=lambda group: (-len(group.normalized_tags), group.order))
    remaining = list(origins)
    groups: list[dict[str, Any]] = []
    for group in sorted_groups:
        group_tags = group.normalized_tags
        if not group_tags:
            continue
        matched: list[dict[str, Any]] = []
        next_remaining: list[dict[str, Any]] = []
        for origin in remaining:
            origin_tags = set(parse_tags(origin.get("tags")))
            normalized = {normalize_tag(tag) for tag in origin_tags}
            if group_tags.issubset(normalized):
                matched.append(origin)
            else:
                next_remaining.append(origin)
        groups.append({"name": group.name, "tags": list(group.tags), "origins": matched})
        remaining = next_remaining
    return {"groups": groups, "unmatched": remaining}

def assign_origins_to_effective_tag_groups(origins: list[dict[str, Any]]) -> dict[str, Any]:
    buckets: dict[tuple[str, ...], dict[str, Any]] = {}
    order: list[tuple[str, ...]] = []
    for origin in origins:
        tags = parse_tags(origin.get("tags"))
        normalized_tags = tuple(normalize_tag(tag) for tag in tags if normalize_tag(tag))
        key = normalized_tags or ("untagged",)
        if key not in buckets:
            buckets[key] = {
                "name": ",".join(tags) if tags else "untagged",
                "tags": tags,
                "origins": [],
            }
            order.append(key)
        buckets[key]["origins"].append(origin)
    return {"groups": [buckets[key] for key in order], "unmatched": []}

def _normalized_tag_set(tags: Any) -> frozenset[str]:
    return frozenset(normalize_tag(tag) for tag in parse_tags(tags) if normalize_tag(tag))

def _daily_output_dir(config: AppConfig) -> Path:
    path = config.daily.output_dir or (config.storage.data_dir / "daily-packages")
    path.mkdir(parents=True, exist_ok=True)
    return path

def _daily_ai_work_dir(config: AppConfig) -> Path:
    return config.daily.ai.work_dir or (config.storage.data_dir / "ai-work")

def _resolve_package_date(raw_date: Any, tz: ZoneInfo) -> date_type:
    if raw_date:
        return date_type.fromisoformat(str(raw_date))
    return datetime.now(tz).date() - timedelta(days=1)

def _zoneinfo(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(name)
    except Exception as exc:
        raise ValueError(f"Invalid timezone: {name}") from exc

def _validate_time_of_day(value: str) -> None:
    if not re.fullmatch(r"\d{2}:\d{2}", value):
        raise ValueError("time_of_day must use HH:MM")
    hour, minute = (int(part) for part in value.split(":", 1))
    if hour > 23 or minute > 59:
        raise ValueError("time_of_day must use a valid 24-hour time")

def _local_iso(value: str, tz: ZoneInfo) -> str | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(tz).isoformat()
    except ValueError:
        return value

def _write_json(path: Path, payload: Any) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

def _new_run_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"

def _slug(value: Any) -> str:
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "-", str(value or "item").strip()).strip("-")
    return slug[:80] or "item"

def _origin_file_stem(origin: dict[str, Any]) -> str:
    return _slug(f"{origin.get('account_id')}-{origin.get('origin_id')}-{origin.get('topic_id') or 0}")

def _payload_bool(payload: dict[str, Any], key: str, default: bool = False) -> bool:
    value = payload.get(key, default)
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return bool(value)

def _truncate_text(value: str, limit: int) -> str:
    if len(value) <= limit:
        return value
    return value[:limit] + "\n...[truncated]"

def _terminate_process(process: subprocess.Popen[str], *, wait_timeout: float = 3) -> None:
    if process.poll() is not None:
        return
    try:
        if os.name == "nt":
            process.terminate()
        else:
            os.killpg(process.pid, signal.SIGTERM)
        process.wait(timeout=wait_timeout)
    except Exception:
        try:
            if os.name == "nt":
                process.kill()
            else:
                os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=1)
        except (subprocess.TimeoutExpired, OSError):
            pass


def _close_stream(stream: TextIO | None) -> None:
    if stream is None:
        return
    try:
        stream.close()
    except (OSError, ValueError):
        pass


def _close_process_pipes(process: subprocess.Popen[str]) -> None:
    for pipe in (process.stdin, process.stdout, process.stderr):
        _close_stream(pipe)
