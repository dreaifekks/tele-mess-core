from __future__ import annotations

import mimetypes
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlencode

from tele_mess_core.archive import ArchiveStore
from tele_mess_core.media import classify_media_type, media_file_extension, media_filename
from tele_mess_core.models import SOURCE_TELEGRAM


def _attach_message_media(store: ArchiveStore, payload: dict[str, Any]) -> None:
    items = payload.get("items") or []
    media_by_message = store.list_media_files_for_messages(items)
    for item in items:
        key = (
            item.get("source"),
            item.get("account_id"),
            item.get("chat_id"),
            item.get("message_id"),
        )
        media = [_media_public_item(media_item) for media_item in media_by_message.get(key, [])]
        item["media_files"] = media
        item["media_count"] = len(media)


def _media_public_item(item: dict[str, Any]) -> dict[str, Any]:
    public = dict(item)
    public["filename"] = media_filename(public.get("file_path"))
    public["file_extension"] = media_file_extension(public.get("file_path"))
    public["media_type"] = classify_media_type(
        public.get("media_kind"),
        public.get("mime_type"),
        public.get("file_path"),
    )
    content_type = _media_content_type(public)
    access_url = _media_access_url(public)
    public["content_type"] = content_type
    public["preview_kind"] = _media_preview_kind(content_type)
    public["access_url"] = access_url
    public["download_url"] = access_url
    return public


def _media_access_url(item: dict[str, Any]) -> str:
    return "/sync/media-files/content?" + urlencode(
        {
            "source": item.get("source") or SOURCE_TELEGRAM,
            "account_id": item.get("account_id") or "",
            "chat_id": item.get("chat_id") or "",
            "message_id": item.get("message_id") or "",
            "file_index": item.get("file_index", 0),
        }
    )


def _media_content_type(item: dict[str, Any]) -> str:
    mime_type = item.get("mime_type")
    if isinstance(mime_type, str) and _safe_http_header_value(mime_type):
        return mime_type
    guessed, _ = mimetypes.guess_type(str(item.get("file_path") or ""))
    return guessed or "application/octet-stream"


def _safe_http_header_value(value: str) -> bool:
    return bool(value) and value.isascii() and all(0x20 <= ord(char) <= 0x7E for char in value)


def _media_preview_kind(content_type: str) -> str:
    if content_type.startswith("image/"):
        return "image"
    if content_type.startswith("video/"):
        return "video"
    if content_type.startswith("audio/"):
        return "audio"
    return "file"


def _content_disposition(filename: str) -> str:
    name = filename or "media"
    fallback = "".join(
        char
        if 0x20 <= ord(char) <= 0x7E and char not in {'"', "\\", "/"}
        else "_"
        for char in name
    )
    fallback = fallback or "media"
    encoded = quote(name, safe="", encoding="utf-8", errors="replace")
    return f'inline; filename="{fallback}"; filename*=UTF-8\'\'{encoded}'


def _operation_event_public_item(item: dict[str, Any]) -> dict[str, Any]:
    public = dict(item)
    error = _operation_event_error(public)
    subject = _operation_event_subject(public)
    public["error"] = error
    public["error_type"] = error.get("type")
    public["auth_state"] = error.get("auth_state")
    public["subject"] = subject
    public["subject_label"] = subject.get("label")
    return public


def _operation_event_error(item: dict[str, Any]) -> dict[str, Any]:
    raw = item.get("raw_json")
    error = dict(raw) if isinstance(raw, dict) else {}
    if item.get("error_code") and not error.get("code"):
        error["code"] = item["error_code"]
    if item.get("message") and not error.get("message"):
        error["message"] = item["message"]
    if item.get("retry_after") is not None and not error.get("retry_after"):
        error["retry_after"] = item["retry_after"]
    return error


def _operation_event_subject(item: dict[str, Any]) -> dict[str, Any]:
    subject_type = item.get("subject_type")
    subject_id = item.get("subject_id")
    subject: dict[str, Any] = {
        "type": subject_type,
        "id": subject_id,
        "account_id": item.get("account_id"),
    }
    if subject_type == "message":
        chat_id, message_id = _parse_message_subject_id(subject_id)
        subject.update(
            {
                "chat_id": item.get("subject_chat_id") or chat_id,
                "message_id": item.get("subject_message_id") or message_id,
                "topic_id": item.get("subject_topic_id"),
                "chat_title": item.get("subject_chat_title"),
                "sent_at": item.get("subject_sent_at"),
                "media_kind": item.get("subject_media_kind"),
                "text": item.get("subject_text"),
            }
        )
        chat_label = item.get("subject_chat_title") or chat_id or subject_id
        subject["label"] = f"{chat_label}/{message_id}" if message_id is not None else str(subject_id or "-")
    elif subject_type == "origin":
        origin_id = item.get("subject_origin_id") or _optional_int_value(subject_id)
        subject.update(
            {
                "origin_id": origin_id,
                "topic_id": item.get("subject_origin_topic_id"),
                "origin_title": item.get("subject_origin_title"),
                "origin_type": item.get("subject_origin_type"),
            }
        )
        subject["label"] = str(item.get("subject_origin_title") or origin_id or subject_id or "-")
    else:
        subject["label"] = str(subject_id or "-")
    return subject


def _parse_message_subject_id(subject_id: Any) -> tuple[int | None, int | None]:
    if not subject_id:
        return None, None
    left, sep, right = str(subject_id).partition("/")
    if not sep:
        return None, _optional_int_value(left)
    return _optional_int_value(left), _optional_int_value(right)


def _optional_int_value(value: Any) -> int | None:
    try:
        if value is None or value == "":
            return None
        return int(value)
    except (TypeError, ValueError):
        return None
