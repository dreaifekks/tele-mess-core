from __future__ import annotations

import hashlib
import json
import re
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Any, Callable

from tele_mess_core.archive import ArchiveStore
from tele_mess_core.config import (
    AppConfig,
    DailyDeliveryConfig,
    app_workspace_dir,
    resolve_account_config,
)
from tele_mess_core.daily_package import (
    _collect_image_paths,
    _collect_media_analysis_targets,
    _iter_origin_payloads,
    _iter_point_origin_payloads,
    _origin_ref,
    build_daily_package,
)
from tele_mess_core.daily_prompts import (
    _analysis_record_payload,
    _artifact_payload,
)
from tele_mess_core.daily_types import (
    AiProviderError,
    AiProviderRuntimeState,
    DAILY_SYSTEMD_BASENAME,
    DailyJobCancelled,
    DailyJobInterrupted,
    DailyJobLeaseLost,
    MESSAGE_POINT_CHUNK_SIZE,
    NO_IMPORTANT_DAILY_SUMMARY_MD,
    NO_POINT_DAILY_SUMMARY_MD,
    _daily_ai_work_dir,
    _daily_output_dir,
    _effective_provider_label,
    _new_run_id,
    _payload_bool,
    _slug,
    _validate_time_of_day,
    _write_json,
    _zoneinfo,
    normalize_tag,
    parse_tags,
)
from tele_mess_core.models import (
    DEFAULT_TIMEZONE,
    DailyMessagePointRecord,
    DailyPackageScheduleRecord,
    DailySummaryDeliveryRecord,
    DailySummaryRecord,
    DailySummaryRunRecord,
    SOURCE_TELEGRAM,
    utc_now_iso,
)


def _summary_progress_counts(package_payload: dict[str, Any], *, include_delivery: bool = False) -> dict[str, int]:
    normal_group_count = len(package_payload.get("normal_groups") or [])
    important_origin_count = len(package_payload.get("important_origins") or [])
    point_origin_count = len(_iter_point_origin_payloads(package_payload))
    point_extraction_count = sum(
        (len(origin_payload.get("messages") or []) + MESSAGE_POINT_CHUNK_SIZE - 1)
        // MESSAGE_POINT_CHUNK_SIZE
        for origin_payload in _iter_point_origin_payloads(package_payload)
    )
    media_count = len(_collect_media_analysis_targets(package_payload))
    important_summary_count = 1 if important_origin_count else 0
    point_summary_count = 1
    delivery_count = (1 + int(bool(important_origin_count))) if include_delivery else 0
    return {
        "media_count": media_count,
        "normal_origin_count": 0,
        "normal_group_count": normal_group_count,
        "important_origin_count": important_origin_count,
        "point_origin_count": point_origin_count,
        "point_extraction_count": point_extraction_count,
        "important_summary_count": important_summary_count,
        "point_summary_count": point_summary_count,
        "final_count": important_summary_count + point_summary_count,
        "delivery_count": delivery_count,
        "total": (
            media_count
            + point_extraction_count
            + important_origin_count
            + important_summary_count
            + point_summary_count
            + delivery_count
        ),
    }

def _summary_progress_payload(
    counts: dict[str, int],
    *,
    current: int,
    label: str,
    phase: str,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "stage": "summary",
        "current": current,
        "total": int(counts.get("total") or 0),
        "label": label,
        "phase": phase,
        "media_count": int(counts.get("media_count") or 0),
        "normal_origin_count": int(counts.get("normal_origin_count") or 0),
        "normal_group_count": int(counts.get("normal_group_count") or 0),
        "important_origin_count": int(counts.get("important_origin_count") or 0),
        "point_origin_count": int(counts.get("point_origin_count") or 0),
        "point_extraction_count": int(counts.get("point_extraction_count") or 0),
        "important_summary_count": int(counts.get("important_summary_count") or 0),
        "point_summary_count": int(counts.get("point_summary_count") or 0),
        "final_count": int(counts.get("final_count") or 0),
        "delivery_count": int(counts.get("delivery_count") or 0),
        **(extra or {}),
    }

def run_daily_summary(
    store: ArchiveStore,
    config: AppConfig,
    *,
    package_run_id: str | None = None,
    run_date: str | None = None,
    timezone_name: str | None = None,
    scope: dict[str, Any] | None = None,
    run_id: str | None = None,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    cancel_check: Callable[[], None] | None = None,
    process_callback: Callable[[subprocess.Popen[str] | None, str], None] | None = None,
    job_owner: tuple[str, str, int] | None = None,
) -> dict[str, Any]:
    package_run = store.get_daily_package_run(package_run_id) if package_run_id else None
    if package_run is None:
        package_run = build_daily_package(
            store,
            config,
            run_date=run_date,
            timezone_name=timezone_name,
            scope=scope,
            job_owner=job_owner,
        )
        package_run_id = package_run["run_id"]
    if package_run.get("status") != "completed":
        raise ValueError(f"Package run is not completed: {package_run_id}")
    package_json_path = Path(str(package_run.get("package_json_path") or ""))
    if not package_json_path.is_file():
        raise ValueError(f"Package JSON is missing for run: {package_run_id}")

    package_payload = json.loads(package_json_path.read_text(encoding="utf-8"))
    delivery = resolve_daily_summary_delivery(store, config)
    progress_counts = _summary_progress_counts(package_payload, include_delivery=delivery.enabled)
    image_count_estimate = len(_collect_image_paths(package_payload))
    run_id = run_id or _new_run_id("sum")
    output_base = Path(str(package_run["output_dir"])) / "analysis" / run_id
    output_root = output_base / f"attempt-{job_owner[2]}" if job_owner is not None else output_base
    summary_path = output_root / "summary.md"
    important_summary_path = output_root / "important-summary.md"
    important_prompt_path = output_root / "important-summary.prompt.md"
    point_summary_path = output_root / "point-summary.md"
    point_prompt_path = output_root / "point-summary.prompt.md"
    output_root.mkdir(parents=True, exist_ok=True)
    scope_json = json.dumps(scope or package_run.get("scope") or {}, ensure_ascii=False, sort_keys=True)
    progress_state = _summary_progress_payload(progress_counts, current=0, label="queued", phase="queued")
    provider_state = AiProviderRuntimeState()
    stats = package_payload.get("stats", {})

    def persist_summary_run(record: DailySummaryRunRecord) -> dict[str, Any]:
        if job_owner is None:
            return store.upsert_daily_summary_run(record)
        persisted = store.upsert_daily_summary_run_for_job(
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
        provider: str,
        image_count: int = image_count_estimate,
        error: str | None = None,
    ) -> DailySummaryRunRecord:
        return DailySummaryRunRecord(
            run_id=run_id,
            status=status,
            package_run_id=str(package_run_id),
            date=package_run.get("date"),
            timezone=package_run.get("timezone"),
            scope_json=scope_json,
            output_dir=str(output_root),
            summary_path=str(summary_path),
            provider=provider,
            origin_count=int(stats.get("point_origin_count") or stats.get("origin_count") or 0),
            group_count=len(package_payload.get("normal_groups") or []),
            image_count=image_count,
            progress_total=int(progress_counts.get("total") or 0),
            progress_current=int(progress.get("current") or 0),
            progress_label=str(progress["label"]),
            progress_json=json.dumps(progress, ensure_ascii=False, sort_keys=True),
            error=error,
            finished_at=None if status == "running" else utc_now_iso(),
        )

    def update_progress(
        current: int,
        label: str,
        phase: str,
        extra: dict[str, Any] | None = None,
    ) -> None:
        nonlocal progress_state
        if cancel_check:
            cancel_check()
        progress_extra = dict(extra or {})
        progress_extra.setdefault("provider", _effective_provider_label(config, provider_state))
        progress_state = _summary_progress_payload(
            progress_counts,
            current=current,
            label=label,
            phase=phase,
            extra=progress_extra,
        )
        persist_summary_run(
            run_record("running", progress_state, provider=str(progress_state["provider"]))
        )
        if progress_callback:
            progress_callback(dict(progress_state))

    message_point_records: list[DailyMessagePointRecord] = []

    def keep_message_points(points: list[dict[str, Any]]) -> None:
        nonlocal message_point_records
        message_point_records = _build_message_point_records(
            run_id=run_id,
            package_run_id=str(package_run_id),
            package_run=package_run,
            provider=_effective_provider_label(config, provider_state),
            points=points,
        )

    update_progress(0, "starting summary", "starting")
    try:
        import tele_mess_core.daily as _daily_mod

        analysis = _daily_mod._run_ai_analysis_pipeline(
            config,
            package_payload,
            output_root,
            combined_summary_path=summary_path,
            important_summary_path=important_summary_path,
            important_prompt_path=important_prompt_path,
            point_summary_path=point_summary_path,
            point_prompt_path=point_prompt_path,
            points_ready_callback=keep_message_points,
            progress_callback=update_progress,
            cancel_check=cancel_check,
            process_callback=process_callback,
            provider_state=provider_state,
        )
        effective_provider = str(
            analysis.get("provider") or _effective_provider_label(config, provider_state)
        )
        image_paths = _collect_image_paths(package_payload)
        important_summary_text = str((analysis.get("important_summary") or {}).get("content") or "")
        point_summary_text = str((analysis.get("point_summary") or {}).get("content") or "")
        summary_records = _build_summary_records(
            run_id=run_id,
            package_run_id=str(package_run_id),
            package_run=package_run,
            package_payload=package_payload,
            provider=effective_provider,
            summary_path=summary_path,
            image_paths=image_paths,
            analysis=analysis,
        )
        delivery_result: dict[str, Any] | None = None
        outbox_items: list[dict[str, Any]] = []
        if delivery.enabled:
            legacy_outbox = store.list_legacy_delivery_outbox(
                summary_run_id=run_id,
                job_id=job_owner[0] if job_owner is not None else None,
            )
            if legacy_outbox:
                legacy_statuses = {str(row.get("status") or "") for row in legacy_outbox}
                if legacy_statuses == {"sent"}:
                    legacy_status = "sent"
                elif "failed" in legacy_statuses:
                    legacy_status = "failed"
                else:
                    legacy_status = "queued"
                first_row = legacy_outbox[0]
                delivery_result = {
                    "enabled": True,
                    "account_id": str(first_row.get("account_id") or delivery.account_id or ""),
                    "origin_id": int(first_row["origin_id"]),
                    "topic_id": int(first_row.get("topic_id") or 0),
                    "status": legacy_status,
                    "message_count": len(legacy_outbox),
                    "outbox_ids": [str(row["outbox_id"]) for row in legacy_outbox],
                    "delivery_kinds": sorted({str(row.get("content_kind") or "summary") for row in legacy_outbox}),
                }
            else:
                from tele_mess_core.telegram.delivery import split_telegram_markdown

                delivery_contents: list[tuple[str, str]] = []
                if package_payload.get("important_origins"):
                    delivery_contents.append(
                        (
                            "important_summary",
                            _summary_delivery_markdown(
                                package_run=package_run,
                                package_payload=package_payload,
                                provider=effective_provider,
                                summary_text=important_summary_text,
                                summary_kind="important",
                            ),
                        )
                    )
                delivery_contents.append(
                    (
                        "point_summary",
                        _summary_delivery_markdown(
                            package_run=package_run,
                            package_payload=package_payload,
                            provider=effective_provider,
                            summary_text=point_summary_text,
                            summary_kind="point",
                        ),
                    )
                )
                for kind, content in delivery_contents:
                    chunks = split_telegram_markdown(content)
                    for index, chunk in enumerate(chunks, start=1):
                        body = f"[{index}/{len(chunks)}]\n\n{chunk}" if len(chunks) > 1 else chunk
                        outbox_items.append(
                            {
                                "outbox_id": f"out_{run_id}_{kind}_{index}",
                                "summary_run_id": run_id,
                                "job_id": job_owner[0] if job_owner is not None else None,
                                "account_id": delivery.account_id,
                                "origin_id": delivery.origin_id,
                                "topic_id": delivery.topic_id,
                                "content_kind": kind,
                                "chunk_index": index,
                                "chunk_count": len(chunks),
                                "content": body,
                            }
                        )
                delivery_result = {
                    **_delivery_target_payload(delivery),
                    "status": "queued",
                    "message_count": len(outbox_items),
                    "outbox_ids": [item["outbox_id"] for item in outbox_items],
                    "delivery_kinds": [kind for kind, _ in delivery_contents],
                }
        _write_summary_analysis_json(
            output_root / "summary.json",
            run_id=run_id,
            package_run_id=str(package_run_id),
            provider=effective_provider,
            image_paths=image_paths,
            summary_path=summary_path,
            analysis=analysis,
            delivery=delivery_result,
        )
        completed_extra: dict[str, Any] = {"provider": effective_provider}
        if delivery_result is not None:
            completed_extra["delivery"] = delivery_result
        completed_record = run_record(
            "completed",
            _summary_progress_payload(
                progress_counts,
                current=int(progress_counts.get("total") or 0),
                label="completed",
                phase="completed",
                extra=completed_extra,
            ),
            provider=effective_provider,
            image_count=len(image_paths),
        )
        published = store.publish_daily_summary(
            completed_record,
            summary_records,
            outbox_items,
            message_points=message_point_records,
            job_owner=job_owner,
        )
        if published is None:
            if job_owner is not None and store.daily_summary_job_cancel_requested(job_owner[0]):
                raise DailyJobCancelled("canceled")
            raise DailyJobLeaseLost(f"lost lease for job {job_owner[0] if job_owner else run_id}")
        return published
    except DailyJobInterrupted:
        raise
    except DailyJobCancelled as exc:
        error = str(exc) or "canceled"
        return persist_summary_run(
            run_record(
                "canceled",
                {**progress_state, "label": "canceled", "phase": "canceled", "error": error},
                provider=_effective_provider_label(config, provider_state),
                error=error,
            )
        )
    except Exception as exc:
        error_progress: dict[str, Any] = {}
        if isinstance(exc, AiProviderError):
            error_progress = {
                "error_kind": exc.kind,
                "retryable": bool(exc.retryable),
                "provider": exc.provider,
            }
        return persist_summary_run(
            run_record(
                "failed",
                {**progress_state, **error_progress, "label": "failed", "phase": "failed", "error": str(exc)},
                provider=_effective_provider_label(config, provider_state),
                error=str(exc),
            )
        )

def daily_summary_delivery_state(store: ArchiveStore, config: AppConfig) -> dict[str, Any]:
    stored = store.get_daily_summary_delivery()
    if stored is not None:
        return {**stored, "source": "database"}
    delivery = config.daily.delivery
    return {
        "enabled": bool(delivery.enabled),
        "account_id": delivery.account_id or None,
        "origin_id": delivery.origin_id,
        "topic_id": int(delivery.topic_id),
        "updated_at": None,
        "source": "config",
    }

def resolve_daily_summary_delivery(store: ArchiveStore, config: AppConfig) -> DailyDeliveryConfig:
    state = daily_summary_delivery_state(store, config)
    return DailyDeliveryConfig(
        enabled=bool(state.get("enabled")),
        account_id=str(state.get("account_id") or ""),
        origin_id=int(state["origin_id"]) if state.get("origin_id") is not None else None,
        topic_id=int(state.get("topic_id") or 0),
    )

def update_daily_summary_delivery(
    store: ArchiveStore,
    config: AppConfig,
    payload: dict[str, Any],
) -> dict[str, Any]:
    current = daily_summary_delivery_state(store, config)
    enabled = _payload_bool(payload, "enabled", bool(current.get("enabled", False)))
    account_id_raw = payload["account_id"] if "account_id" in payload else current.get("account_id")
    origin_id_raw = payload["origin_id"] if "origin_id" in payload else current.get("origin_id")
    topic_id_raw = payload["topic_id"] if "topic_id" in payload else current.get("topic_id", 0)
    account_id = str(account_id_raw or "").strip() or None
    origin_id = None if origin_id_raw in (None, "") else int(origin_id_raw)
    topic_id = 0 if topic_id_raw in (None, "") else int(topic_id_raw)
    if topic_id < 0:
        raise ValueError("daily summary delivery topic_id must be zero or positive")
    if enabled:
        if not account_id:
            raise ValueError("daily summary delivery account_id is required when enabled is true")
        if origin_id is None:
            raise ValueError("daily summary delivery origin_id is required when enabled is true")
        resolve_account_config(config, store, account_id)
    stored = store.set_daily_summary_delivery(
        DailySummaryDeliveryRecord(
            enabled=enabled,
            account_id=account_id,
            origin_id=origin_id,
            topic_id=topic_id,
            updated_at=utc_now_iso(),
        )
    )
    return {**stored, "source": "database"}

def _delivery_target_payload(delivery: DailyDeliveryConfig) -> dict[str, Any]:
    return {
        "account_id": delivery.account_id,
        "origin_id": delivery.origin_id,
        "topic_id": delivery.topic_id,
    }

def _write_summary_analysis_json(
    path: Path,
    *,
    run_id: str,
    package_run_id: str,
    provider: str,
    image_paths: list[str],
    summary_path: Path,
    analysis: dict[str, Any],
    delivery: dict[str, Any] | None,
) -> None:
    payload = {
        "run_id": run_id,
        "package_run_id": package_run_id,
        "provider": provider,
        "image_paths": image_paths,
        "summary_path": str(summary_path),
        "analysis": _analysis_record_payload(analysis),
        "delivery": delivery,
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

def _summary_delivery_markdown(
    *,
    package_run: dict[str, Any],
    package_payload: dict[str, Any],
    provider: str,
    summary_text: str,
    summary_kind: str = "important",
) -> str:
    date = str(package_payload.get("date") or package_run.get("date") or "unknown")
    timezone_name = str(package_payload.get("timezone") or package_run.get("timezone") or "")
    if summary_kind == "point":
        title = "# Daily Message Point Summary"
        tag_text = "#point"
    else:
        title = "# Important Daily Summary"
        tags = _collect_important_summary_tags(package_payload)
        hashtags = [_telegram_hashtag(tag) for tag in tags]
        tag_text = " ".join(hashtag for hashtag in hashtags if hashtag) or "#important"
    header = [
        title,
        "",
        f"- Date: `{date}`",
    ]
    if timezone_name:
        header.append(f"- Timezone: `{timezone_name}`")
    header.extend(
        [
            f"- Tags: {tag_text}",
            f"- Summary provider: `{provider}`",
            "",
        ]
    )
    body = str(summary_text or "").strip()
    return "\n".join(header) + "\n" + (body or "_No summary content._") + "\n"

def _telegram_hashtag(tag: str) -> str:
    cleaned = re.sub(r"[^\w]+", "_", str(tag or "").strip(), flags=re.UNICODE).strip("_")
    return f"#{cleaned}" if cleaned else ""

def _build_summary_records(
    *,
    run_id: str,
    package_run_id: str,
    package_run: dict[str, Any],
    package_payload: dict[str, Any],
    provider: str,
    summary_path: Path,
    image_paths: list[str],
    analysis: dict[str, Any] | None = None,
) -> list[DailySummaryRecord]:
    stats = package_payload.get("stats") or {}
    now = utc_now_iso()
    analysis = analysis or {}
    date = str(package_run.get("date") or package_payload.get("date") or "")
    timezone_name = str(package_run.get("timezone") or package_payload.get("timezone") or "")
    scope_json = json.dumps(package_payload.get("scope") or package_run.get("scope") or {}, ensure_ascii=False, sort_keys=True)
    records: list[DailySummaryRecord] = []

    for artifact in analysis.get("important_origins") or []:
        metadata = artifact.get("metadata") or {}
        origin = metadata.get("origin") or {}
        tags = parse_tags(origin.get("tags"))
        origin_ref = _origin_ref_from_summary(origin)
        title = str(origin.get("title") or origin_ref or "important")
        content = str(artifact.get("content") or "")
        artifact_images = list(artifact.get("image_paths") or [])
        content_json = _summary_record_content_json(
            package_run_id=package_run_id,
            package_run=package_run,
            record_type="important_origin",
            tags=tags,
            image_paths=artifact_images,
            artifact=artifact,
            final_summary_path=summary_path,
        )
        records.append(
            DailySummaryRecord(
                summary_id=f"{run_id}--important--{_slug(origin_ref or title)}",
                run_id=run_id,
                record_type="important_origin",
                package_run_id=package_run_id,
                date=date or None,
                timezone=timezone_name or None,
                scope_json=scope_json,
                tags_json=json.dumps(tags, ensure_ascii=False),
                tags_csv=",".join(tags),
                important=True,
                provider=provider,
                title=f"Important Summary {date} - {title}" if date else f"Important Summary - {title}",
                content_md=content,
                content_json=json.dumps(content_json, ensure_ascii=False, sort_keys=True),
                summary_path=str(artifact.get("output_path") or summary_path),
                origin_count=1,
                group_count=0,
                image_count=len(artifact_images),
                content_length=len(content),
                created_at=now,
                updated_at=now,
            )
        )

    important_summary = analysis.get("important_summary") or {}
    if package_payload.get("important_origins") and important_summary:
        important_tags = _collect_important_summary_tags(package_payload)
        important_content = str(important_summary.get("content") or "")
        content_json = _summary_record_content_json(
            package_run_id=package_run_id,
            package_run=package_run,
            record_type="important_daily",
            tags=important_tags,
            image_paths=image_paths,
            artifact=important_summary,
            final_summary_path=summary_path,
        )
        records.append(
            DailySummaryRecord(
                summary_id=f"{run_id}--important-daily",
                run_id=run_id,
                record_type="important_daily",
                package_run_id=package_run_id,
                date=date or None,
                timezone=timezone_name or None,
                scope_json=scope_json,
                tags_json=json.dumps(important_tags, ensure_ascii=False),
                tags_csv=",".join(important_tags),
                important=True,
                provider=provider,
                title=f"Important Daily Summary {date}" if date else "Important Daily Summary",
                content_md=important_content,
                content_json=json.dumps(content_json, ensure_ascii=False, sort_keys=True),
                summary_path=str(important_summary.get("output_path") or summary_path),
                origin_count=len(package_payload.get("important_origins") or []),
                group_count=0,
                image_count=len(image_paths),
                content_length=len(important_content),
                created_at=now,
                updated_at=now,
            )
        )

    point_summary = analysis.get("point_summary") or {}
    point_content = str(point_summary.get("content") or "")
    point_tags = ["point"]
    point_content_json = _summary_record_content_json(
        package_run_id=package_run_id,
        package_run=package_run,
        record_type="point_daily",
        tags=point_tags,
        image_paths=[],
        artifact=point_summary,
        final_summary_path=summary_path,
    )
    records.append(
        DailySummaryRecord(
            summary_id=f"{run_id}--point-daily",
            run_id=run_id,
            record_type="point_daily",
            package_run_id=package_run_id,
            date=date or None,
            timezone=timezone_name or None,
            scope_json=scope_json,
            tags_json=json.dumps(point_tags, ensure_ascii=False),
            tags_csv="point",
            important=False,
            provider=provider,
            title=f"Daily Message Point Summary {date}" if date else "Daily Message Point Summary",
            content_md=point_content,
            content_json=json.dumps(point_content_json, ensure_ascii=False, sort_keys=True),
            summary_path=str(point_summary.get("output_path") or summary_path),
            origin_count=int(stats.get("point_origin_count") or stats.get("origin_count") or 0),
            group_count=0,
            image_count=0,
            content_length=len(point_content),
            created_at=now,
            updated_at=now,
        )
    )
    return records

def _build_message_point_records(
    *,
    run_id: str,
    package_run_id: str,
    package_run: dict[str, Any],
    provider: str,
    points: list[dict[str, Any]],
) -> list[DailyMessagePointRecord]:
    date = str(package_run.get("date") or "")
    timezone_name = str(package_run.get("timezone") or "")
    now = utc_now_iso()
    records: list[DailyMessagePointRecord] = []
    for index, point in enumerate(points, start=1):
        source_refs = list(point.get("source_refs") or [])
        identity = json.dumps(
            {
                "run_id": run_id,
                "source": point.get("source"),
                "account_id": point.get("account_id"),
                "origin_id": point.get("origin_id"),
                "topic_id": point.get("topic_id"),
                "source_refs": source_refs,
                "content": point.get("content"),
                "index": index,
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        point_id = f"point_{hashlib.sha256(identity.encode('utf-8')).hexdigest()[:24]}"
        tags = parse_tags(point.get("tags"))
        records.append(
            DailyMessagePointRecord(
                point_id=point_id,
                run_id=run_id,
                package_run_id=package_run_id,
                date=date,
                timezone=timezone_name,
                source=str(point.get("source") or SOURCE_TELEGRAM),
                account_id=str(point.get("account_id") or ""),
                origin_id=int(point.get("origin_id") or 0),
                topic_id=int(point.get("topic_id") or 0),
                origin_title=str(point.get("origin_title") or "") or None,
                message_id=int(point["message_id"]) if point.get("message_id") is not None else None,
                occurred_at=str(point.get("local_occurred_at") or point.get("occurred_at") or date),
                tags_json=json.dumps(tags, ensure_ascii=False),
                tags_csv=",".join(tags),
                content=str(point.get("content") or ""),
                telegram_deeplink=str(point.get("telegram_deeplink") or "") or None,
                permalink=str(point.get("permalink") or "") or None,
                importance_score=int(point.get("importance_score") or 3),
                importance_reason=str(point.get("importance_reason") or "") or None,
                origin_important=bool(point.get("origin_important")),
                source_refs_json=json.dumps(source_refs, ensure_ascii=False),
                provider=provider,
                created_at=now,
                updated_at=now,
            )
        )
    return records

def _summary_record_content_json(
    *,
    package_run_id: str,
    package_run: dict[str, Any],
    record_type: str,
    tags: list[str],
    image_paths: list[str],
    artifact: dict[str, Any],
    final_summary_path: Path,
    full_analysis: dict[str, Any] | None = None,
) -> dict[str, Any]:
    payload = {
        "record_type": record_type,
        "package_run_id": package_run_id,
        "package_json_path": package_run.get("package_json_path"),
        "package_md_path": package_run.get("package_md_path"),
        "final_summary_path": str(final_summary_path),
        "tags": tags,
        "tags_csv": ",".join(tags),
        "image_paths": image_paths,
        "artifact": _artifact_payload(artifact),
    }
    if full_analysis is not None:
        payload["analysis"] = _analysis_record_payload(full_analysis)
    return payload

def _origin_ref_from_summary(origin: dict[str, Any]) -> str:
    return f"{origin.get('account_id')}/{origin.get('origin_id')}/{origin.get('topic_id') or 0}"

def _collect_important_summary_tags(package_payload: dict[str, Any]) -> list[str]:
    tags: list[str] = []
    seen: set[str] = set()
    for origin_payload in package_payload.get("important_origins") or []:
        for tag in parse_tags((origin_payload.get("origin") or {}).get("tags")):
            normalized = normalize_tag(tag)
            if normalized and normalized not in seen:
                seen.add(normalized)
                tags.append(tag)
    return tags

def format_combined_daily_summary(
    *,
    important_content: str,
    point_content: str,
) -> str:
    return (
        "# Daily Analysis\n\n"
        "## Important Full Summary\n\n"
        + str(important_content or "").strip()
        + "\n\n## Daily Message Point Summary\n\n"
        + str(point_content or "").strip()
        + "\n"
    )

def _write_combined_daily_summary(
    path: Path,
    *,
    important_content: str,
    point_content: str,
) -> None:
    path.write_text(
        format_combined_daily_summary(
            important_content=important_content,
            point_content=point_content,
        ),
        encoding="utf-8",
    )

def can_reconstruct_daily_summary(
    store: ArchiveStore,
    summary_run_id: str,
    *,
    expect_important: bool = False,
) -> bool:
    legacy = store.get_daily_summary_record(summary_id=summary_run_id, include_deleted=True)
    if legacy is not None and legacy.get("content_md") is not None:
        return True
    point_rec = store.get_daily_summary_record(
        run_id=summary_run_id,
        record_type="point_daily",
        include_deleted=True,
    )
    if point_rec is None or point_rec.get("content_md") is None:
        return False
    if expect_important:
        important_rec = store.get_daily_summary_record(
            run_id=summary_run_id,
            record_type="important_daily",
            include_deleted=True,
        )
        if important_rec is None or important_rec.get("content_md") is None:
            return False
    return True

def reconstruct_daily_summary_markdown(
    store: ArchiveStore,
    run_id: str,
    *,
    include_deleted: bool = True,
) -> str | None:
    legacy = store.get_daily_summary_record(summary_id=run_id, include_deleted=include_deleted)
    if legacy is not None and legacy.get("content_md") is not None:
        return str(legacy["content_md"])
    important_rec = store.get_daily_summary_record(
        run_id=run_id,
        record_type="important_daily",
        include_deleted=include_deleted,
    )
    point_rec = store.get_daily_summary_record(
        run_id=run_id,
        record_type="point_daily",
        include_deleted=include_deleted,
    )
    if important_rec is None and point_rec is None:
        return None
    important_md = (
        str(important_rec["content_md"])
        if (important_rec is not None and important_rec.get("content_md") is not None)
        else NO_IMPORTANT_DAILY_SUMMARY_MD
    )
    point_md = (
        str(point_rec["content_md"])
        if (point_rec is not None and point_rec.get("content_md") is not None)
        else NO_POINT_DAILY_SUMMARY_MD
    )
    return format_combined_daily_summary(
        important_content=important_md,
        point_content=point_md,
    )

def update_daily_package_schedule(
    store: ArchiveStore,
    config: AppConfig,
    payload: dict[str, Any],
) -> dict[str, Any]:
    current = store.get_daily_package_schedule()
    scope = payload.get("scope", current.get("scope") or {})
    if not isinstance(scope, dict):
        raise ValueError("scope must be an object")
    time_of_day = str(payload.get("time_of_day", current.get("time_of_day") or "08:00"))
    _validate_time_of_day(time_of_day)
    timezone_name = str(payload.get("timezone", current.get("timezone") or DEFAULT_TIMEZONE))
    _zoneinfo(timezone_name)
    enabled = _payload_bool(payload, "enabled", bool(current.get("enabled", False)))
    system_manager = str(payload.get("system_manager", current.get("system_manager") or "systemd-user"))
    installed = bool(current.get("installed", False))
    last_installed_at = current.get("last_installed_at")
    last_error = None
    if system_manager != "systemd-user":
        last_error = f"Unsupported system_manager: {system_manager}"
    else:
        install_result = install_daily_package_timer(
            config,
            {
                "enabled": enabled,
                "time_of_day": time_of_day,
                "timezone": timezone_name,
                "scope": scope,
                "system_manager": system_manager,
            },
            activate=_payload_bool(payload, "activate_systemd", False),
        )
        installed = install_result["installed"]
        last_installed_at = install_result["last_installed_at"]
        last_error = install_result.get("last_error")

    return store.set_daily_package_schedule(
        DailyPackageScheduleRecord(
            enabled=enabled,
            time_of_day=time_of_day,
            timezone=timezone_name,
            scope_json=json.dumps(scope, ensure_ascii=False, sort_keys=True),
            system_manager=system_manager,
            installed=installed,
            last_installed_at=last_installed_at,
            last_error=last_error,
            updated_at=utc_now_iso(),
        )
    )

def install_daily_package_timer(
    config: AppConfig,
    schedule: dict[str, Any],
    *,
    activate: bool = False,
) -> dict[str, Any]:
    if config.config_path is None:
        return {"installed": False, "last_installed_at": None, "last_error": "config_path is required"}
    systemd_dir = config.daily.systemd_user_dir or (Path.home() / ".config" / "systemd" / "user")
    try:
        systemd_dir.mkdir(parents=True, exist_ok=True)
        service_path = systemd_dir / f"{DAILY_SYSTEMD_BASENAME}.service"
        timer_path = systemd_dir / f"{DAILY_SYSTEMD_BASENAME}.timer"
        service_path.write_text(_systemd_service(config), encoding="utf-8")
        timer_path.write_text(
            _systemd_timer(
                time_of_day=str(schedule.get("time_of_day") or "08:00"),
                timezone_name=str(schedule.get("timezone") or DEFAULT_TIMEZONE),
            ),
            encoding="utf-8",
        )
        if activate:
            subprocess.run(["systemctl", "--user", "daemon-reload"], check=True, capture_output=True, text=True, timeout=30)
            timer_unit = f"{DAILY_SYSTEMD_BASENAME}.timer"
            if schedule.get("enabled"):
                subprocess.run(["systemctl", "--user", "enable", "--now", timer_unit], check=True, capture_output=True, text=True, timeout=30)
            else:
                subprocess.run(["systemctl", "--user", "disable", "--now", timer_unit], check=True, capture_output=True, text=True, timeout=30)
        return {"installed": True, "last_installed_at": utc_now_iso(), "last_error": None}
    except Exception as exc:
        return {"installed": False, "last_installed_at": None, "last_error": str(exc)}

def read_run_content(store: ArchiveStore, run_type: str, run_id: str, content_format: str) -> tuple[str, str]:
    if run_type == "package":
        item = store.get_daily_package_run(run_id)
        if item is None:
            raise ValueError("Unknown daily package run")
        path = item.get("package_json_path") if content_format == "json" else item.get("package_md_path")
        if not path:
            raise ValueError(f"Daily package intermediate files have expired for run: {run_id}")
    elif run_type == "summary":
        item = store.get_daily_summary_run(run_id)
        if item is None:
            raise ValueError("Unknown daily summary run")
        path = item.get("summary_path")
        content_format = "md"
        if path:
            try:
                return Path(str(path)).read_text(encoding="utf-8"), "text/markdown; charset=utf-8"
            except FileNotFoundError:
                pass
        reconstructed = reconstruct_daily_summary_markdown(store, run_id, include_deleted=True)
        if reconstructed is not None:
            return reconstructed, "text/markdown; charset=utf-8"
        if not path:
            raise ValueError(f"Daily summary artifact files have expired for run: {run_id}")
    else:
        raise ValueError("Unknown run type")
    file_path = Path(str(path))
    if not file_path.is_file():
        raise ValueError("Run content file is missing")
    content_type = "application/json; charset=utf-8" if content_format == "json" else "text/markdown; charset=utf-8"
    return file_path.read_text(encoding="utf-8"), content_type

def _systemd_service(config: AppConfig) -> str:
    config_path = str(config.config_path)
    exec_start = " ".join(
        [
            "/usr/bin/env",
            shlex.quote(config.daily.cli_path),
            "--workspace",
            shlex.quote(str(app_workspace_dir(config))),
            "--config",
            shlex.quote(config_path),
            "daily-run",
            "--scheduled",
            "--enqueue-only",
        ]
    )
    return "\n".join(
        [
            "[Unit]",
            "Description=tele-mess-core daily package and summary run",
            "After=network-online.target",
            "Wants=network-online.target",
            "",
            "[Service]",
            "Type=oneshot",
            f"WorkingDirectory={shlex.quote(str(app_workspace_dir(config)))}",
            "Environment=PYTHONUNBUFFERED=1",
            "TimeoutStartSec=0",
            f"ExecStart={exec_start}",
            "",
        ]
    )

def _systemd_timer(time_of_day: str, timezone_name: str) -> str:
    _validate_time_of_day(time_of_day)
    _zoneinfo(timezone_name)
    return "\n".join(
        [
            "[Unit]",
            "Description=Run tele-mess-core daily package and summary",
            "",
            "[Timer]",
            f"OnCalendar=*-*-* {time_of_day}:00 {timezone_name}",
            "Persistent=true",
            f"Unit={DAILY_SYSTEMD_BASENAME}.service",
            "",
            "[Install]",
            "WantedBy=timers.target",
            "",
        ]
    )
