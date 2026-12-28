from __future__ import annotations

import json
import mimetypes
import re
from pathlib import Path
from typing import Any

from tele_mess_core.daily_package import (
    _is_image_media,
    _origin_image_paths,
    _origin_ref,
    _telegram_deeplink,
)
from tele_mess_core.daily_types import (
    AiProviderResult,
    _slug,
    _truncate_text,
    normalize_tag,
    parse_tags,
)
from tele_mess_core.models import SOURCE_TELEGRAM, utc_now_iso


def _message_point_output_schema() -> dict[str, Any]:
    return {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "points": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {
                        "source_message_ids": {
                            "type": "array",
                            "items": {"type": "integer"},
                            "minItems": 1,
                            "maxItems": 20,
                        },
                        "tags": {
                            "type": "array",
                            "items": {"type": "string"},
                            "maxItems": 12,
                        },
                        "content": {"type": "string"},
                        "importance_score": {"type": "integer", "minimum": 1, "maximum": 5},
                        "importance_reason": {"type": "string"},
                    },
                    "required": [
                        "source_message_ids",
                        "tags",
                        "content",
                        "importance_score",
                        "importance_reason",
                    ],
                },
            }
        },
        "required": ["points"],
    }

def _message_point_extraction_prompt(
    origin_payload: dict[str, Any],
    messages: list[dict[str, Any]],
    media_artifacts: dict[str, dict[str, Any]],
) -> str:
    origin = origin_payload.get("origin") or {}
    tag_instruction = _tag_specific_instruction(origin.get("tags"))
    evidence: list[dict[str, Any]] = []
    for message in messages:
        media_evidence = []
        for media in message.get("media_files") or []:
            file_path = str(media.get("file_path") or "")
            artifact = media_artifacts.get(file_path) or {}
            media_evidence.append(
                {
                    "file_path": file_path,
                    "file_name": Path(file_path).name if file_path else "",
                    "media_kind": media.get("media_kind"),
                    "analysis": _truncate_text(str(artifact.get("content") or ""), 3000),
                }
            )
        evidence.append(
            {
                "message_id": message.get("message_id"),
                "speaker": message.get("speaker"),
                "sent_at": message.get("sent_at"),
                "local_sent_at": message.get("local_sent_at"),
                "text": message.get("text"),
                "media": media_evidence,
            }
        )
    return (
        "TASK: message_point_extraction\n"
        "你是 Telegram 每日消息点提取器。请从当前批次中提取独立、可复用、值得后续查看的信息点，"
        "覆盖事实、事件、公告、观点变化、资源、链接、数值、时间、决定、行动项、风险与机会。"
        "合并表达同一件事的相邻消息，跳过纯表情、问候、重复转发和没有上下文的低价值闲聊。\n"
        "每个 point 只返回输入中真实存在的 `source_message_ids`；不要返回时间或 URL，"
        "系统会从这些消息 ID 回填可信的时间和 Telegram deeplink。"
        "`content` 必须是一句可脱离聊天上下文理解的中文描述，不得编造输入中没有的信息。\n"
        "`importance_score` 使用 1-5：1=低价值背景，2=可参考，3=有明确价值，4=重要，5=紧急或高影响；"
        "来源是否 important 与单个 point 的 score 是两个不同概念。"
        "`tags` 使用简短内容标签，不带 #；`importance_reason` 用一句话说明评分依据。\n"
        "严格按提供的 JSON Schema 输出，不要输出 Markdown、代码围栏或额外说明。\n\n"
        f"{tag_instruction}\n"
        "Origin metadata:\n"
        f"{json.dumps(origin, ensure_ascii=False, indent=2)}\n\n"
        "Message evidence:\n"
        f"{json.dumps(evidence, ensure_ascii=False, indent=2)}\n"
    )

def _validated_message_points(
    content: str,
    *,
    origin_payload: dict[str, Any],
    messages: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    payload = _parse_json_object(content)
    raw_points = payload.get("points") if isinstance(payload, dict) else None
    if not isinstance(raw_points, list):
        return []
    message_by_id = {
        int(message["message_id"]): message
        for message in messages
        if message.get("message_id") is not None
    }
    origin = origin_payload.get("origin") or {}
    origin_tags = parse_tags(origin.get("tags"))
    normalized: list[dict[str, Any]] = []
    seen: set[tuple[tuple[int, ...], str]] = set()
    for raw in raw_points:
        if not isinstance(raw, dict):
            continue
        raw_source_ids = raw.get("source_message_ids")
        raw_tags = raw.get("tags")
        if not isinstance(raw_source_ids, list) or not 1 <= len(raw_source_ids) <= 20:
            continue
        if not isinstance(raw_tags, list) or len(raw_tags) > 12 or any(
            not isinstance(tag, str) for tag in raw_tags
        ):
            continue
        source_ids: list[int] = []
        for value in raw_source_ids:
            try:
                message_id = int(value)
            except (TypeError, ValueError):
                continue
            if message_id in message_by_id and message_id not in source_ids:
                source_ids.append(message_id)
        content_text = str(raw.get("content") or "").strip()
        try:
            importance_score = int(raw.get("importance_score"))
        except (TypeError, ValueError):
            continue
        if not source_ids or not content_text or not 1 <= importance_score <= 5:
            continue
        dedupe_key = (tuple(source_ids), content_text.casefold())
        if dedupe_key in seen:
            continue
        seen.add(dedupe_key)
        source_messages = [message_by_id[message_id] for message_id in source_ids]
        primary = source_messages[0]
        tags = parse_tags([*origin_tags, *parse_tags(raw_tags)])
        deeplink = next(
            (str(message.get("telegram_deeplink")) for message in source_messages if message.get("telegram_deeplink")),
            None,
        )
        permalink = next(
            (str(message.get("permalink")) for message in source_messages if message.get("permalink")),
            None,
        )
        normalized.append(
            {
                "source": str(origin.get("source") or SOURCE_TELEGRAM),
                "account_id": str(origin.get("account_id") or ""),
                "origin_id": int(origin.get("origin_id") or 0),
                "topic_id": int(origin.get("topic_id") or 0),
                "origin_title": str(origin.get("title") or "") or None,
                "origin_important": bool(origin.get("important")),
                "message_id": int(primary["message_id"]),
                "occurred_at": str(primary.get("sent_at") or "") or None,
                "local_occurred_at": str(primary.get("local_sent_at") or "") or None,
                "tags": tags,
                "content": content_text,
                "telegram_deeplink": deeplink,
                "permalink": permalink,
                "importance_score": importance_score,
                "importance_reason": str(raw.get("importance_reason") or "").strip() or None,
                "source_message_ids": source_ids,
                "source_refs": [
                    f"{origin.get('account_id')}/{origin.get('origin_id')}/{origin.get('topic_id') or 0}/{message_id}"
                    for message_id in source_ids
                ],
            }
        )
    return normalized

def _parse_json_object(content: str) -> dict[str, Any]:
    text = str(content or "").strip()
    fenced = re.fullmatch(r"```(?:json)?\s*(.*?)\s*```", text, flags=re.DOTALL | re.IGNORECASE)
    if fenced:
        text = fenced.group(1).strip()
    try:
        value = json.loads(text)
    except json.JSONDecodeError:
        start = text.find("{")
        end = text.rfind("}")
        if start < 0 or end <= start:
            return {}
        try:
            value = json.loads(text[start : end + 1])
        except json.JSONDecodeError:
            return {}
    return value if isinstance(value, dict) else {}

def _daily_point_summary_prompt(
    package_payload: dict[str, Any],
    message_points: list[dict[str, Any]],
) -> str:
    compact_points = [
        {
            "time": point.get("local_occurred_at") or point.get("occurred_at"),
            "tags": point.get("tags") or [],
            "content": point.get("content"),
            "telegram_deeplink": point.get("telegram_deeplink"),
            "importance_score": point.get("importance_score"),
            "origin_title": point.get("origin_title"),
            "origin_ref": f"{point.get('account_id')}/{point.get('origin_id')}/{point.get('topic_id') or 0}",
            "source_message_ids": point.get("source_message_ids") or [],
        }
        for point in message_points
    ]
    return (
        "TASK: daily_point_summary\n"
        "你是 Telegram 每日消息点日报编辑器。输入是已经验证并持久化前标准化的 message points；"
        "不要回看或重新概括原始消息，也不要添加输入之外的事实。\n"
        "输出可直接发送到 Telegram 的 Markdown：先给出 3-8 条 Highest Priority Points，"
        "再按时间段和 tag 聚合当日信息点。每个主题保留关键内容、重要程度和可用的 Telegram deeplink；"
        "合并重复 point，但不要丢失不同来源的冲突、数值、日期、资源或行动项。"
        "最后给出 Watch Next。不要输出逐条原始消息流水账，不要输出 JSON。\n\n"
        "Daily metadata:\n"
        f"{json.dumps({'date': package_payload.get('date'), 'timezone': package_payload.get('timezone'), 'point_count': len(compact_points)}, ensure_ascii=False, indent=2)}\n\n"
        "Validated message points:\n"
        f"{json.dumps(compact_points, ensure_ascii=False, indent=2)}\n"
    )

def _media_descriptor(origin_payload: dict[str, Any], message: dict[str, Any], media: dict[str, Any]) -> dict[str, Any]:
    origin = origin_payload.get("origin") or {}
    file_path = str(media.get("file_path") or "")
    return {
        "source": origin.get("source"),
        "account_id": origin.get("account_id"),
        "origin_id": origin.get("origin_id"),
        "topic_id": origin.get("topic_id") or 0,
        "origin_title": origin.get("title"),
        "origin_tags": origin.get("tags") or [],
        "message_id": message.get("message_id"),
        "local_sent_at": message.get("local_sent_at"),
        "speaker": message.get("speaker"),
        "message_text": message.get("text"),
        "file_index": media.get("file_index"),
        "file_path": file_path,
        "file_name": Path(file_path).name if file_path else "",
        "media_kind": media.get("media_kind"),
        "mime_type": media.get("mime_type"),
        "content_type": media.get("content_type"),
        "file_size": media.get("file_size"),
    }

def _media_image_analysis_prompt(descriptor: dict[str, Any]) -> str:
    return (
        "TASK: media_image_analysis\n"
        "你是 Telegram 每日归档中的图片分析器。请只基于提供的图片和元数据输出 Markdown。\n"
        "目标：判断图片是文字为主、图像信息为主、混合，或无法判断；文字为主时做 OCR；"
        "图像信息为主时提取可见事实、图表/截图含义和与消息文本的关系。\n"
        "输出固定包含：\n"
        "- `classification`: text_dominant | image_info | mixed | unclear\n"
        "- `ocr_text`: 若有可读文字，尽量完整转写；没有则写 none\n"
        "- `visual_facts`: 图像中的客观信息\n"
        "- `archive_content`: 可插入后续 important/group 分析的内容片段\n"
        "- `source_refs`: file_path、origin、message_id\n\n"
        "Media metadata:\n"
        f"{json.dumps(descriptor, ensure_ascii=False, indent=2)}\n"
    )

def _media_reference_markdown(descriptor: dict[str, Any]) -> str:
    return "\n".join(
        [
            "# Media File Reference",
            "",
            f"- file_path: `{descriptor.get('file_path')}`",
            f"- file_name: `{descriptor.get('file_name')}`",
            f"- media_kind: `{descriptor.get('media_kind')}`",
            f"- mime_type: `{descriptor.get('mime_type') or descriptor.get('content_type')}`",
            f"- origin: `{descriptor.get('account_id')}/{descriptor.get('origin_id')}/{descriptor.get('topic_id')}`",
            f"- message_id: `{descriptor.get('message_id')}`",
            "",
            "This long or non-image media item is preserved by path and file name only.",
            "",
        ]
    )

def _tag_specific_instruction(*tag_values: Any) -> str:
    tags: list[str] = []
    for value in tag_values:
        tags.extend(parse_tags(value))
    if "info" not in {normalize_tag(tag) for tag in tags}:
        return ""
    return (
        "Tag-specific instruction for `info`:\n"
        "这个 tag 表示当前分组/来源的核心目标是获取信息。请重点收集群组中的信息点并返回："
        "事实、公告、事件、资源、链接、数值、时间、行动项、争议点和 source_refs。"
        "不要只做闲聊氛围、情绪或泛泛摘要；低价值闲聊可以标为 noise，但有信息量的短句也要保留。\n"
    )

def _topic_summary_instruction() -> str:
    return (
        "Readable summary format:\n"
        "- 不要把输入消息机械地逐条重排成消息列表；先按话题、事件、线索或决策聚合。\n"
        "- 每个 topic 使用 `### 主题标题 ([起始消息](telegram_deeplink 或 source_ref))`，链接取该 topic 第一条关键消息；"
        "优先使用 `telegram_deeplink` 这种 `tg://` 链接，不要把网页版 `https://t.me/...` 当作首选链接。"
        "如果没有 telegram_deeplink，就在标题或 bullet 中保留 origin title/message_id。\n"
        "- 每个 topic 下用 2-5 条 bullet 写清楚发生了什么、谁在讨论、关键结论/资源/数值/时间、后续行动。\n"
        "- 低价值闲聊、重复表情和无上下文短句合并进 `低价值/噪声`，不要逐条复述。\n"
        "- 保留必要 source_refs，但不要为了引用而把每条消息都展开成独立 bullet。\n"
    )

def _important_origin_analysis_prompt(
    origin_payload: dict[str, Any],
    media_artifacts: dict[str, dict[str, Any]],
) -> str:
    payload = _compact_origin_for_analysis(origin_payload, media_artifacts, message_limit=None)
    tag_instruction = _tag_specific_instruction((origin_payload.get("origin") or {}).get("tags"))
    return (
        "TASK: important_origin_analysis\n"
        "你是 Telegram 每日归档的 important origin 分析器。这个 origin 需要单独分析，不能只并入普通 tag group。\n"
        "important origin 永远按全量消息处理：输入中的 messages 已包含查询时间窗内全部消息，"
        "必须扫描全部消息文本、发言人、时间和 source_refs，不要做 200 条截断摘要；"
        "但最终输出要按话题/事件/决策聚合，不要把全部消息按时间顺序机械列出来。\n"
        "请先做 `Segment Importance Scan`：按时间段/讨论段落判断重要度，再根据 media 所在消息或前后上下文的重要度决定是否处理 media。"
        "只有重要上下文中的图片才需要 OCR/视觉事实提取并插入记录；低重要度 media 只列出路径和跳过原因。"
        "PDF/视频等长内容只保留路径和文件名，除非上下文显示它是重要信息源。\n"
        f"{_topic_summary_instruction()}"
        "输出 Markdown，包含：\n"
        "## Important Topic / Event Summary\n"
        "## Segment Importance Scan\n"
        "## Important Decisions / Action Items / Risks\n"
        "## Tags\n"
        "## Media Handling\n"
        "## Source Refs\n\n"
        f"{tag_instruction}\n"
        "Important origin package:\n"
        f"{json.dumps(payload, ensure_ascii=False, indent=2)}\n"
    )

def _important_daily_summary_prompt(
    package_payload: dict[str, Any],
    *,
    important_artifacts: list[dict[str, Any]],
    media_artifacts: dict[str, dict[str, Any]],
) -> str:
    payload = {
        "run_id": package_payload.get("run_id"),
        "date": package_payload.get("date"),
        "timezone": package_payload.get("timezone"),
        "stats": package_payload.get("stats"),
        "important_origin_analyses": [
            {
                "origin": artifact.get("metadata", {}).get("origin"),
                "analysis": _truncate_text(str(artifact.get("content") or ""), 12000),
            }
            for artifact in important_artifacts
        ],
        "media_references": [
            {
                "file_path": artifact.get("metadata", {}).get("file_path"),
                "task": artifact.get("task"),
                "content": _truncate_text(str(artifact.get("content") or ""), 3000),
            }
            for artifact in media_artifacts.values()
        ],
    }
    return (
        "TASK: important_daily_summary\n"
        "你是每日 Telegram 归档的 important 全量总结器。请只基于已经完成的 important origin 全量分析"
        "以及相关 media 证据输出 Markdown；不得混入 normal origin 或 message point summary。"
        "最终读者需要一份可浏览的 important 日报，不需要看到逐条消息流水账。\n"
        "要求：\n"
        "1. 先给出 Important Highlights，每个重点按主题/事件写标题、起始消息链接和 2-5 条 bullet。\n"
        "2. 汇总跨 important origin 的决定、行动项、风险、机会、资源、数值和时间。\n"
        "3. 把图片 OCR/图像分析作为内容依据引用；PDF/视频只引用路径和文件名，不编造内容。\n"
        "4. 每个结论尽量保留 source_refs，引用 origin title/message_id/file_path。\n"
        "5. 输出应是可直接阅读的 Markdown，不要返回 JSON。\n"
        f"{_topic_summary_instruction()}\n"
        "Analysis inputs:\n"
        f"{json.dumps(payload, ensure_ascii=False, indent=2)}\n"
    )

def _compact_origin_for_analysis(
    origin_payload: dict[str, Any],
    media_artifacts: dict[str, dict[str, Any]],
    *,
    message_limit: int | None = 200,
) -> dict[str, Any]:
    messages = []
    raw_messages = origin_payload.get("messages") or []
    included_messages = raw_messages if message_limit is None else raw_messages[:message_limit]
    truncated_message_count = 0 if message_limit is None else max(0, len(raw_messages) - message_limit)
    for message in included_messages:
        media_files = []
        for media in message.get("media_files") or []:
            file_path = str(media.get("file_path") or "")
            artifact = media_artifacts.get(file_path)
            media_files.append(
                {
                    **media,
                    "file_name": Path(file_path).name if file_path else "",
                    "image_markdown": f"![media]({file_path})" if _is_image_media(media) and file_path else None,
                    "analysis_task": artifact.get("task") if artifact else None,
                    "analysis": _truncate_text(str((artifact or {}).get("content") or ""), 5000),
                }
            )
        messages.append(
            {
                "message_id": message.get("message_id"),
                "speaker": message.get("speaker"),
                "local_sent_at": message.get("local_sent_at"),
                "text": message.get("text"),
                "permalink": message.get("permalink"),
                "telegram_deeplink": message.get("telegram_deeplink") or _telegram_deeplink(message),
                "media_files": media_files,
            }
        )
    return {
        "origin": origin_payload.get("origin"),
        "package_meta": origin_payload.get("package_meta"),
        "message_count": len(raw_messages),
        "full_content_policy": (
            "all_messages_included"
            if truncated_message_count == 0
            else f"first_{message_limit}_messages_included"
        ),
        "messages": messages,
        "truncated_message_count": truncated_message_count,
    }

def _static_artifact(
    *,
    task: str,
    output_path: Path,
    content: str,
    metadata: dict[str, Any],
) -> dict[str, Any]:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(content, encoding="utf-8")
    return {
        "task": task,
        "id": _slug(output_path.stem),
        "output_path": str(output_path),
        "prompt_path": None,
        "output_schema_path": None,
        "content": content,
        "image_paths": [],
        "generated_by_ai": False,
        "provider": "static",
        "metadata": metadata,
    }

def _artifact_payload(artifact: dict[str, Any]) -> dict[str, Any]:
    if not artifact:
        return {}
    return {
        "task": artifact.get("task"),
        "id": artifact.get("id"),
        "output_path": artifact.get("output_path"),
        "prompt_path": artifact.get("prompt_path"),
        "output_schema_path": artifact.get("output_schema_path"),
        "image_paths": artifact.get("image_paths") or [],
        "generated_by_ai": bool(artifact.get("generated_by_ai")),
        "provider": artifact.get("provider"),
        "metadata": artifact.get("metadata") or {},
        "content": artifact.get("content") or "",
    }

def _analysis_record_payload(analysis: dict[str, Any]) -> dict[str, Any]:
    return {
        "provider": analysis.get("provider"),
        "task_count": (
            len(analysis.get("media") or [])
            + len(analysis.get("message_point_extractions") or [])
            + len(analysis.get("important_origins") or [])
            + (1 if analysis.get("important_summary") else 0)
            + (1 if analysis.get("point_summary") else 0)
        ),
        "media": [_artifact_payload(item) for item in analysis.get("media") or []],
        "message_point_extractions": [
            _artifact_payload(item) for item in analysis.get("message_point_extractions") or []
        ],
        "message_points": list(analysis.get("message_points") or []),
        "normal_origins": [],
        "normal_groups": [],
        "important_origins": [_artifact_payload(item) for item in analysis.get("important_origins") or []],
        "important_summary": _artifact_payload(analysis.get("important_summary") or {}),
        "point_summary": _artifact_payload(analysis.get("point_summary") or {}),
        "final": _artifact_payload(analysis.get("final") or {}),
    }
