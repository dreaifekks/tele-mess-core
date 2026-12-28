from __future__ import annotations

import json
import os
import shlex
import subprocess
import sys
import time as time_module
from pathlib import Path
from typing import Any, Callable

from tele_mess_core.codex_limits import (
    CodexRateLimitStatus,
    codex_app_server_command,
    read_codex_rate_limit_status,
)
from tele_mess_core.config import AppConfig
from tele_mess_core.daily_package import (
    _collect_image_paths,
    _collect_media_analysis_targets,
    _is_image_media,
    _iter_point_origin_payloads,
    _origin_image_paths,
    _origin_ref,
)
from tele_mess_core.daily_prompts import (
    _analysis_record_payload,
    _artifact_payload,
    _daily_point_summary_prompt,
    _important_daily_summary_prompt,
    _important_origin_analysis_prompt,
    _media_descriptor,
    _media_image_analysis_prompt,
    _media_reference_markdown,
    _message_point_extraction_prompt,
    _message_point_output_schema,
    _parse_json_object,
    _static_artifact,
    _validated_message_points,
)
from tele_mess_core.daily_types import (
    AiProviderError,
    AiProviderResult,
    AiProviderRuntimeState,
    DailyJobCancelled,
    DailyJobInterrupted,
    MESSAGE_POINT_CHUNK_SIZE,
    NO_IMPORTANT_DAILY_SUMMARY_MD,
    NO_POINT_DAILY_SUMMARY_MD,
    _close_process_pipes,
    _daily_ai_work_dir,
    _daily_output_dir,
    _effective_provider_label,
    _origin_file_stem,
    _slug,
    _terminate_process,
    _write_json,
)
from tele_mess_core.models import utc_now_iso


def _run_ai_analysis_pipeline(
    config: AppConfig,
    package_payload: dict[str, Any],
    output_root: Path,
    *,
    combined_summary_path: Path,
    important_summary_path: Path,
    important_prompt_path: Path,
    point_summary_path: Path,
    point_prompt_path: Path,
    points_ready_callback: Callable[[list[dict[str, Any]]], None] | None = None,
    progress_callback: Callable[[int, str, str, dict[str, Any] | None], None] | None = None,
    cancel_check: Callable[[], None] | None = None,
    process_callback: Callable[[subprocess.Popen[str] | None, str], None] | None = None,
    provider_state: AiProviderRuntimeState,
) -> dict[str, Any]:
    completed = 0

    def mark_started(label: str, phase: str, extra: dict[str, Any] | None = None) -> None:
        if progress_callback:
            progress_callback(completed, label, phase, extra)

    def mark_completed(label: str, phase: str, extra: dict[str, Any] | None = None) -> None:
        nonlocal completed
        completed += 1
        if progress_callback:
            progress_callback(completed, label, phase, extra)

    stages_dir = output_root / "stages"
    if cancel_check:
        cancel_check()
    mark_started("analyzing media", "media")
    media_artifacts = _analyze_package_media(
        config,
        package_payload,
        stages_dir / "media",
        progress_done=mark_completed,
        cancel_check=cancel_check,
        process_callback=process_callback,
        provider_state=provider_state,
    )

    point_artifacts: list[dict[str, Any]] = []
    message_points: list[dict[str, Any]] = []
    point_dir = stages_dir / "message-points"
    for origin_payload in _iter_point_origin_payloads(package_payload):
        origin_ref = _origin_ref(origin_payload)
        messages = list(origin_payload.get("messages") or [])
        chunk_count = (len(messages) + MESSAGE_POINT_CHUNK_SIZE - 1) // MESSAGE_POINT_CHUNK_SIZE
        for chunk_index, start in enumerate(range(0, len(messages), MESSAGE_POINT_CHUNK_SIZE), start=1):
            chunk = messages[start : start + MESSAGE_POINT_CHUNK_SIZE]
            label = f"extracting points {origin_ref} ({chunk_index}/{chunk_count})"
            progress_extra = {
                "origin_ref": origin_ref,
                "chunk_index": chunk_index,
                "chunk_count": chunk_count,
                "message_count": len(chunk),
            }
            mark_started(label, "message_points", progress_extra)
            if cancel_check:
                cancel_check()
            artifact = _run_ai_task(
                config,
                "message_point_extraction",
                _message_point_extraction_prompt(origin_payload, chunk, media_artifacts),
                point_dir / f"{_slug(origin_ref)}--{chunk_index:03d}.json",
                image_paths=[],
                metadata={
                    "origin": origin_payload.get("origin") or {},
                    **progress_extra,
                },
                output_schema=_message_point_output_schema(),
                cancel_check=cancel_check,
                process_callback=process_callback,
                provider_state=provider_state,
            )
            extracted = _validated_message_points(
                str(artifact.get("content") or ""),
                origin_payload=origin_payload,
                messages=chunk,
            )
            if str(artifact.get("provider") or "").startswith("openai-compatible:"):
                fallback_payload = _parse_json_object(str(artifact.get("content") or ""))
                fallback_points = fallback_payload.get("points") if isinstance(fallback_payload, dict) else None
                if not isinstance(fallback_points, list) or (fallback_points and not extracted):
                    raise AiProviderError(
                        "OpenAI-compatible fallback returned invalid message-point JSON",
                        kind="fallback_invalid_structured_output",
                        provider=str(artifact.get("provider") or "openai-compatible"),
                        retryable=True,
                    )
            artifact["metadata"]["point_count"] = len(extracted)
            point_artifacts.append(artifact)
            message_points.extend(extracted)
            mark_completed(
                f"extracted {len(extracted)} points from {origin_ref} ({chunk_index}/{chunk_count})",
                "message_points",
                {**progress_extra, "point_count": len(extracted)},
            )

    mark_started(
        f"persisting {len(message_points)} message points",
        "message_points",
        {"point_count": len(message_points)},
    )
    if points_ready_callback:
        points_ready_callback(list(message_points))

    important_artifacts: list[dict[str, Any]] = []
    important_dir = stages_dir / "important-origins"
    for origin_payload in package_payload.get("important_origins") or []:
        origin_ref = _origin_ref(origin_payload)
        image_paths = _origin_image_paths(origin_payload, limit=None)
        mark_started(
            f"analyzing important {origin_ref}",
            "important_origin",
            {"origin_ref": origin_ref, "image_count": len(image_paths)},
        )
        if cancel_check:
            cancel_check()
        prompt = _important_origin_analysis_prompt(origin_payload, media_artifacts)
        artifact = _run_ai_task(
            config,
            "important_origin_analysis",
            prompt,
            important_dir / f"{_slug(origin_ref)}.md",
            image_paths=image_paths,
            metadata={
                "origin": origin_payload.get("origin") or {},
                "image_paths": image_paths,
            },
            cancel_check=cancel_check,
            process_callback=process_callback,
            provider_state=provider_state,
        )
        important_artifacts.append(artifact)
        mark_completed(
            f"analyzed important {origin_ref}",
            "important_origin",
            {"origin_ref": origin_ref, "image_count": len(image_paths)},
        )

    if important_artifacts:
        mark_started("writing important daily summary", "important_summary")
        if cancel_check:
            cancel_check()
        important_artifact = _run_ai_task(
            config,
            "important_daily_summary",
            _important_daily_summary_prompt(
                package_payload,
                important_artifacts=important_artifacts,
                media_artifacts=media_artifacts,
            ),
            important_summary_path,
            image_paths=[],
            prompt_path=important_prompt_path,
            metadata={
                "package_run_id": package_payload.get("run_id"),
                "date": package_payload.get("date"),
                "timezone": package_payload.get("timezone"),
            },
            cancel_check=cancel_check,
            process_callback=process_callback,
            provider_state=provider_state,
        )
        mark_completed("wrote important daily summary", "important_summary")
    else:
        important_artifact = _static_artifact(
            task="important_daily_summary",
            output_path=important_summary_path,
            content=NO_IMPORTANT_DAILY_SUMMARY_MD,
            metadata={"package_run_id": package_payload.get("run_id")},
        )

    mark_started("writing daily point summary", "point_summary", {"point_count": len(message_points)})
    if cancel_check:
        cancel_check()
    if message_points:
        point_summary_artifact = _run_ai_task(
            config,
            "daily_point_summary",
            _daily_point_summary_prompt(package_payload, message_points),
            point_summary_path,
            image_paths=[],
            prompt_path=point_prompt_path,
            metadata={
                "package_run_id": package_payload.get("run_id"),
                "date": package_payload.get("date"),
                "timezone": package_payload.get("timezone"),
                "point_count": len(message_points),
            },
            cancel_check=cancel_check,
            process_callback=process_callback,
            provider_state=provider_state,
        )
    else:
        point_summary_artifact = _static_artifact(
            task="daily_point_summary",
            output_path=point_summary_path,
            content=NO_POINT_DAILY_SUMMARY_MD,
            metadata={
                "package_run_id": package_payload.get("run_id"),
                "point_count": 0,
            },
        )
    mark_completed("wrote daily point summary", "point_summary", {"point_count": len(message_points)})

    from tele_mess_core.daily_summary import _write_combined_daily_summary

    _write_combined_daily_summary(
        combined_summary_path,
        important_content=str(important_artifact.get("content") or ""),
        point_content=str(point_summary_artifact.get("content") or ""),
    )
    analysis = {
        "media": list(media_artifacts.values()),
        "message_point_extractions": point_artifacts,
        "message_points": message_points,
        "important_origins": important_artifacts,
        "important_summary": important_artifact,
        "point_summary": point_summary_artifact,
        "final": important_artifact,
        "provider": _effective_provider_label(config, provider_state),
    }
    _write_json(output_root / "analysis.json", _analysis_record_payload(analysis))
    return analysis

def _analyze_package_media(
    config: AppConfig,
    package_payload: dict[str, Any],
    output_dir: Path,
    *,
    progress_done: Callable[[str, str, dict[str, Any] | None], None] | None = None,
    cancel_check: Callable[[], None] | None = None,
    process_callback: Callable[[subprocess.Popen[str] | None, str], None] | None = None,
    provider_state: AiProviderRuntimeState,
) -> dict[str, dict[str, Any]]:
    output_dir.mkdir(parents=True, exist_ok=True)
    artifacts: dict[str, dict[str, Any]] = {}
    for target in _collect_media_analysis_targets(package_payload):
        if cancel_check:
            cancel_check()
        origin_payload = target["origin_payload"]
        message = target["message"]
        media = target["media"]
        file_path = str(media.get("file_path") or "")
        descriptor = _media_descriptor(origin_payload, message, media)
        stem = _slug(f"{descriptor['account_id']}-{descriptor['origin_id']}-{descriptor['message_id']}-{descriptor['file_index']}")
        output_path = output_dir / f"{stem}.md"
        if _is_image_media(media) and Path(file_path).is_file():
            prompt = _media_image_analysis_prompt(descriptor)
            artifacts[file_path] = _run_ai_task(
                config,
                "media_image_analysis",
                prompt,
                output_path,
                image_paths=[file_path],
                metadata=descriptor,
                cancel_check=cancel_check,
                process_callback=process_callback,
                provider_state=provider_state,
            )
        else:
            content = _media_reference_markdown(descriptor)
            output_path.write_text(content, encoding="utf-8")
            artifacts[file_path] = {
                "task": "media_file_reference",
                "id": stem,
                "output_path": str(output_path),
                "prompt_path": None,
                "content": content,
                "image_paths": [],
                "generated_by_ai": False,
                "provider": "static",
                "metadata": descriptor,
            }
        if progress_done:
            progress_done(
                f"analyzed media {Path(file_path).name}",
                "media",
                {"file_path": file_path, "media_kind": media.get("media_kind")},
            )
    return artifacts

def _run_ai_task(
    config: AppConfig,
    task_name: str,
    prompt: str,
    output_path: Path,
    *,
    image_paths: list[str],
    metadata: dict[str, Any],
    prompt_path: Path | None = None,
    output_schema: dict[str, Any] | None = None,
    cancel_check: Callable[[], None] | None = None,
    process_callback: Callable[[subprocess.Popen[str] | None, str], None] | None = None,
    provider_state: AiProviderRuntimeState,
) -> dict[str, Any]:
    if cancel_check:
        cancel_check()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    prompt_path = prompt_path or output_path.with_suffix(".prompt.md")
    prompt_path.parent.mkdir(parents=True, exist_ok=True)
    prompt_path.write_text(prompt, encoding="utf-8")
    output_schema_path = output_path.with_suffix(".schema.json") if output_schema is not None else None
    if output_schema_path is not None:
        output_schema_path.write_text(
            json.dumps(output_schema, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    provider_result = _run_summary_provider(
        config,
        prompt,
        output_path,
        image_paths,
        task_name=task_name,
        output_schema_path=output_schema_path,
        cancel_check=cancel_check,
        process_callback=process_callback,
        provider_state=provider_state,
    )
    content = provider_result.content
    if output_path.exists():
        content = output_path.read_text(encoding="utf-8")
    else:
        output_path.write_text(content, encoding="utf-8")
    return {
        "task": task_name,
        "id": _slug(output_path.stem),
        "output_path": str(output_path),
        "prompt_path": str(prompt_path),
        "output_schema_path": str(output_schema_path) if output_schema_path else None,
        "content": content,
        "image_paths": image_paths,
        "generated_by_ai": provider_result.generated_by_ai,
        "provider": provider_result.provider,
        "metadata": metadata,
    }

def _run_summary_provider(
    config: AppConfig,
    prompt: str,
    output_path: Path,
    image_paths: list[str],
    *,
    task_name: str = "summary",
    output_schema_path: Path | None = None,
    cancel_check: Callable[[], None] | None = None,
    process_callback: Callable[[subprocess.Popen[str] | None, str], None] | None = None,
    provider_state: AiProviderRuntimeState,
) -> AiProviderResult:
    if cancel_check:
        cancel_check()
    if config.daily.ai.provider == "disabled":
        text = (
            '{"points": []}\n'
            if output_schema_path is not None
            else f"# AI Task Disabled\n\nTask: `{task_name}`\n\nAI provider is disabled for this run.\n"
        )
        output_path.write_text(text, encoding="utf-8")
        provider_state.register("disabled")
        return AiProviderResult(content=text, provider="disabled", generated_by_ai=False)
    import tele_mess_core.daily as _daily_mod

    fallback = config.daily.ai.fallback
    if (
        fallback.enabled
        and not provider_state.fallback_active
        and not provider_state.codex_limit_preflight_checked
    ):
        provider_state.codex_limit_preflight_checked = True
        status = _daily_mod._read_codex_limit_status(config, cancel_check=cancel_check)
        if status is not None and status.reached:
            provider_state.activate_fallback(
                reason=f"codex_usage_limit_preflight:{status.reason or 'reached'}"
            )
    if provider_state.fallback_active:
        return _daily_mod._run_openai_fallback_provider(
            config,
            prompt,
            output_path,
            image_paths,
            task_name=task_name,
            output_schema_path=output_schema_path,
            cancel_check=cancel_check,
            process_callback=process_callback,
            provider_state=provider_state,
        )
    try:
        return _daily_mod._run_codex_provider(
            config,
            prompt,
            output_path,
            image_paths,
            task_name=task_name,
            output_schema_path=output_schema_path,
            cancel_check=cancel_check,
            process_callback=process_callback,
            provider_state=provider_state,
        )
    except AiProviderError as exc:
        if not fallback.enabled:
            raise
        fallback_reason: str | None = None
        if exc.kind == "codex_usage_limit":
            fallback_reason = exc.kind
        elif exc.kind == "codex_failed":
            status = _daily_mod._read_codex_limit_status(config, cancel_check=cancel_check)
            if status is not None and status.reached:
                fallback_reason = f"codex_usage_limit_confirmed:{status.reason or 'reached'}"
        if fallback_reason is None:
            raise
        provider_state.activate_fallback(reason=fallback_reason)
        return _daily_mod._run_openai_fallback_provider(
            config,
            prompt,
            output_path,
            image_paths,
            task_name=task_name,
            output_schema_path=output_schema_path,
            cancel_check=cancel_check,
            process_callback=process_callback,
            provider_state=provider_state,
        )

def _run_codex_provider(
    config: AppConfig,
    prompt: str,
    output_path: Path,
    image_paths: list[str],
    *,
    task_name: str,
    output_schema_path: Path | None,
    cancel_check: Callable[[], None] | None,
    process_callback: Callable[[subprocess.Popen[str] | None, str], None] | None,
    provider_state: AiProviderRuntimeState,
) -> AiProviderResult:
    command = _expand_command(
        config.daily.ai.command,
        output_path,
        image_paths,
        task_name=task_name,
        model=config.daily.ai.model,
        output_schema_path=output_schema_path,
    )
    ai_work_dir = _daily_ai_work_dir(config)
    ai_work_dir.mkdir(parents=True, exist_ok=True)
    process = subprocess.Popen(
        command,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        cwd=str(ai_work_dir),
        start_new_session=(os.name != "nt"),
    )
    deadline = time_module.monotonic() + max(1, int(config.daily.ai.timeout_seconds))
    input_text: str | None = prompt
    try:
        if process_callback:
            process_callback(process, task_name)
        while True:
            if cancel_check:
                cancel_check()
            timeout = max(0.1, min(0.5, deadline - time_module.monotonic()))
            try:
                stdout, stderr = process.communicate(input=input_text, timeout=timeout)
                break
            except subprocess.TimeoutExpired:
                input_text = None
                if time_module.monotonic() >= deadline:
                    _terminate_process(process)
                    raise AiProviderError(
                        f"Codex CLI timed out after {config.daily.ai.timeout_seconds} seconds",
                        kind="codex_timeout",
                        provider="codex-cli",
                    )
    except (DailyJobCancelled, DailyJobInterrupted):
        _terminate_process(process)
        raise
    finally:
        _close_process_pipes(process)
        if process_callback:
            process_callback(None, task_name)
    if cancel_check:
        cancel_check()
    if process.returncode != 0:
        detail = stderr.strip() or stdout.strip() or f"exit code {process.returncode}"
        raise _codex_provider_error(detail, returncode=int(process.returncode))
    if output_path.exists():
        content = output_path.read_text(encoding="utf-8")
        provider_state.register("codex-cli")
        return AiProviderResult(content=content, provider="codex-cli")
    if stdout.strip():
        output_path.write_text(stdout, encoding="utf-8")
        provider_state.register("codex-cli")
        return AiProviderResult(content=stdout, provider="codex-cli")
    raise AiProviderError(
        "Codex CLI completed without writing output",
        kind="codex_empty_output",
        provider="codex-cli",
    )

def _codex_provider_error(detail: str, *, returncode: int) -> AiProviderError:
    lines = [line.strip() for line in detail.splitlines() if line.strip()]
    tail = "\n".join(lines[-64:])[-16_384:].replace("’", "'").lower()
    usage_limit_markers = (
        "you've hit your usage limit",
        "you have hit your usage limit",
        "you've reached your weekly limit",
        "usage_limit_reached",
        "usage_limit_exceeded",
        "workspace_owner_credits_depleted",
        "workspace_member_credits_depleted",
        "workspace_owner_usage_limit_reached",
        "workspace_member_usage_limit_reached",
    )
    if any(marker in tail for marker in usage_limit_markers):
        return AiProviderError(
            "Codex usage limit reached",
            kind="codex_usage_limit",
            provider="codex-cli",
            retryable=True,
        )
    return AiProviderError(
        f"Codex CLI failed with exit code {returncode}",
        kind="codex_failed",
        provider="codex-cli",
    )

def _read_codex_limit_status(
    config: AppConfig,
    *,
    cancel_check: Callable[[], None] | None,
) -> CodexRateLimitStatus | None:
    command = codex_app_server_command(config.daily.ai.command)
    if command is None:
        return None
    return read_codex_rate_limit_status(
        command,
        timeout_seconds=min(10.0, max(1.0, float(config.daily.ai.timeout_seconds))),
        cancel_check=cancel_check,
    )

def _run_openai_fallback_provider(
    config: AppConfig,
    prompt: str,
    output_path: Path,
    image_paths: list[str],
    *,
    task_name: str,
    output_schema_path: Path | None,
    cancel_check: Callable[[], None] | None,
    process_callback: Callable[[subprocess.Popen[str] | None, str], None] | None,
    provider_state: AiProviderRuntimeState,
) -> AiProviderResult:
    fallback = config.daily.ai.fallback
    if not fallback.enabled or fallback.api_key_file is None:
        raise AiProviderError(
            "Codex usage limit reached and no fallback provider is configured",
            kind="codex_usage_limit",
            provider="codex-cli",
            retryable=True,
        )
    command = [
        sys.executable,
        "-m",
        "tele_mess_core.openai_fallback",
        "--base-url",
        fallback.base_url,
        "--model",
        fallback.model,
        "--api-key-file",
        str(fallback.api_key_file),
        "--timeout",
        str(config.daily.ai.timeout_seconds),
    ]
    if fallback.supports_images:
        command.append("--supports-images")
    if fallback.supports_json_schema:
        command.append("--supports-json-schema")
    output_schema = None
    if output_schema_path is not None and output_schema_path.is_file():
        output_schema = json.loads(output_schema_path.read_text(encoding="utf-8"))
    request_payload = json.dumps(
        {
            "task_name": task_name,
            "prompt": prompt,
            "image_paths": image_paths,
            "redact_roots": [
                str(config.storage.data_dir),
                str(_daily_output_dir(config)),
                str(_daily_ai_work_dir(config)),
            ],
            "output_schema": output_schema,
        },
        ensure_ascii=False,
    )
    ai_work_dir = _daily_ai_work_dir(config)
    ai_work_dir.mkdir(parents=True, exist_ok=True)
    process = subprocess.Popen(
        command,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        cwd=str(ai_work_dir),
        start_new_session=(os.name != "nt"),
    )
    deadline = time_module.monotonic() + max(1, int(config.daily.ai.timeout_seconds) + 5)
    input_text: str | None = request_payload
    try:
        if process_callback:
            process_callback(process, f"{task_name}:fallback")
        while True:
            if cancel_check:
                cancel_check()
            timeout = max(0.1, min(0.5, deadline - time_module.monotonic()))
            try:
                stdout, _stderr = process.communicate(input=input_text, timeout=timeout)
                break
            except subprocess.TimeoutExpired:
                input_text = None
                if time_module.monotonic() >= deadline:
                    _terminate_process(process)
                    raise AiProviderError(
                        f"OpenAI-compatible fallback timed out after {config.daily.ai.timeout_seconds} seconds",
                        kind="fallback_timeout",
                        provider=f"openai-compatible:{fallback.model}",
                        retryable=True,
                    )
    except (DailyJobCancelled, DailyJobInterrupted):
        _terminate_process(process)
        raise
    finally:
        _close_process_pipes(process)
        if process_callback:
            process_callback(None, f"{task_name}:fallback")
    if cancel_check:
        cancel_check()
    try:
        payload = json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise AiProviderError(
            "OpenAI-compatible fallback returned an invalid local response",
            kind="fallback_protocol",
            provider=f"openai-compatible:{fallback.model}",
            retryable=True,
        ) from exc
    if not isinstance(payload, dict) or not payload.get("ok"):
        message = (
            str(payload.get("error") or "OpenAI-compatible fallback failed")
            if isinstance(payload, dict)
            else "OpenAI-compatible fallback failed"
        )
        raise AiProviderError(
            message,
            kind=str(payload.get("kind") or "fallback_failed") if isinstance(payload, dict) else "fallback_failed",
            provider=f"openai-compatible:{fallback.model}",
            retryable=bool(payload.get("retryable")) if isinstance(payload, dict) else True,
        )
    content = str(payload.get("content") or "")
    if not content.strip():
        raise AiProviderError(
            "OpenAI-compatible fallback returned empty output",
            kind="fallback_empty_output",
            provider=f"openai-compatible:{fallback.model}",
            retryable=True,
        )
    output_path.write_text(content, encoding="utf-8")
    provider = str(payload.get("provider") or f"openai-compatible:{fallback.model}")
    provider_state.register(provider)
    return AiProviderResult(
        content=content,
        provider=provider,
        generated_by_ai=bool(payload.get("generated_by_ai", True)),
    )

def _expand_command(
    command: list[str],
    output_path: Path,
    image_paths: list[str],
    *,
    task_name: str = "summary",
    model: str = "",
    output_schema_path: Path | None = None,
) -> list[str]:
    expanded: list[str] = []
    image_args: list[str] = []
    for path in image_paths:
        image_args.extend(["--image", path])
    for token in command:
        if token == "{images}":
            expanded.extend(image_args)
        elif token == "{model}":
            if model:
                expanded.extend(["--model", model])
        elif token == "{output_schema}":
            if output_schema_path is not None:
                expanded.extend(["--output-schema", str(output_schema_path)])
        else:
            expanded.append(
                token.replace("{output}", str(output_path))
                .replace("{task}", task_name)
                .replace("{model}", model)
                .replace("{output_schema}", str(output_schema_path or ""))
            )
    executable = Path(expanded[0]).name.lower() if expanded else ""
    if executable in {"codex", "codex.exe"} and "exec" in expanded:
        insert_at = expanded.index("exec") + 1
        if "--ephemeral" not in expanded:
            expanded.insert(insert_at, "--ephemeral")
            insert_at += 1
        has_sandbox = any(
            token in {"-s", "--sandbox"}
            or token.startswith(("-s=", "--sandbox="))
            for token in expanded
        )
        if not has_sandbox:
            expanded[insert_at:insert_at] = ["--sandbox", "read-only"]
            insert_at += 2
        if _codex_feature_override(expanded, "hooks") is None:
            expanded[insert_at:insert_at] = ["--disable", "hooks"]
            insert_at += 2
        has_model = any(
            token in {"-m", "--model"} or token.startswith("--model=")
            for token in expanded
        )
        if model and not has_model:
            expanded[insert_at:insert_at] = ["--model", model]
            insert_at += 2
        has_output_schema = any(
            token == "--output-schema" or token.startswith("--output-schema=")
            for token in expanded
        )
        if output_schema_path is not None and not has_output_schema:
            expanded[insert_at:insert_at] = ["--output-schema", str(output_schema_path)]
    return expanded

def _codex_feature_override(command: list[str], feature: str) -> bool | None:
    """Return the last explicit Codex feature override, if one is present."""

    override: bool | None = None
    for index, token in enumerate(command):
        for flag, enabled in (("--enable", True), ("--disable", False)):
            if token == flag and index + 1 < len(command) and command[index + 1] == feature:
                override = enabled
            elif token == f"{flag}={feature}":
                override = enabled
        if token in {"-c", "--config"} and index + 1 < len(command):
            setting = command[index + 1].replace(" ", "").lower()
        elif token.startswith(("-c=", "--config=")):
            setting = token.split("=", 1)[1].replace(" ", "").lower()
        else:
            setting = ""
        if setting == f"features.{feature.lower()}=true":
            override = True
        elif setting == f"features.{feature.lower()}=false":
            override = False
    return override
