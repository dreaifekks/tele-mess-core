from __future__ import annotations

from typing import Any

from tele_mess_core.media import MEDIA_TYPES
from tele_mess_core.models import DEFAULT_TIMEZONE


def _object(
    properties: dict[str, Any],
    *,
    required: list[str] | None = None,
    description: str = "",
    additional_properties: bool | None = None,
) -> dict[str, Any]:
    schema: dict[str, Any] = {"type": "object", "properties": properties}
    if required:
        schema["required"] = required
    if description:
        schema["description"] = description
    if additional_properties is not None:
        schema["additionalProperties"] = additional_properties
    return schema


def _array(item_ref: str) -> dict[str, Any]:
    return {"type": "array", "items": {"$ref": f"#/components/schemas/{item_ref}"}}


def _items_response(item_ref: str) -> dict[str, Any]:
    return _object({"items": _array(item_ref)}, required=["items"])


def _page_response(item_ref: str) -> dict[str, Any]:
    return _object(
        {
            "items": _array(item_ref),
            "next_cursor": {"type": "integer"},
            "has_more": {"type": "boolean"},
        },
        required=["items", "next_cursor", "has_more"],
    )


def _item_response(item_ref: str) -> dict[str, Any]:
    return _object({"item": {"$ref": f"#/components/schemas/{item_ref}"}}, required=["item"])


def _delete_response(extra: dict[str, Any]) -> dict[str, Any]:
    return _object({"deleted_rows": {"type": "integer"}, **extra})


SCHEMAS: dict[str, dict[str, Any]] = {
    "ErrorResponse": _object(
        {
            "error": {"type": "string"},
            "detail": {"type": "string"},
        },
        required=["error"],
    ),
    "HealthResponse": _object(
        {
            "ok": {"type": "boolean"},
            "database_id": {"type": "string"},
            "schema_version": {"type": "integer"},
            "message_count": {"type": "integer"},
            "last_event_seq": {"type": "integer"},
            "operation_error_count": {"type": "integer"},
            "media_download_pending": {"type": "integer"},
            "media_download_failed": {"type": "integer"},
            "server_time": {"type": "string"},
        },
        required=["ok", "schema_version", "message_count", "last_event_seq"],
    ),
    "StateResponse": _object(
        {
            "database_id": {"type": "string"},
            "schema_version": {"type": "integer"},
            "message_count": {"type": "integer"},
            "last_event_seq": {"type": "integer"},
            "operation_error_count": {"type": "integer"},
            "media_download_pending": {"type": "integer"},
            "media_download_failed": {"type": "integer"},
            "server_time": {"type": "string"},
        },
        required=["schema_version", "message_count", "last_event_seq"],
    ),
    "CapabilitiesResponse": _object(
        {
            "mode": {"type": "string"},
            "sync": {"type": "array", "items": {"type": "string"}},
            "management": {"type": "array", "items": {"type": "string"}},
            "auth_flow": {"type": "object"},
            "api_contract": {"type": "object"},
            "mcp": {"type": "object"},
        },
        required=["mode", "sync", "management"],
    ),
    "McpJsonRpcMessage": _object(
        {
            "jsonrpc": {"type": "string", "enum": ["2.0"]},
            "id": {"type": ["string", "integer"]},
            "method": {"type": "string"},
            "params": {"type": "object"},
        },
        required=["jsonrpc", "method"],
        description="One JSON-RPC 2.0 request, or a notification when id is omitted.",
    ),
    "McpJsonRpcResponse": _object(
        {
            "jsonrpc": {"type": "string", "enum": ["2.0"]},
            "id": {"type": ["string", "integer", "null"]},
            "result": {"type": "object"},
            "error": _object(
                {"code": {"type": "integer"}, "message": {"type": "string"}},
                required=["code", "message"],
            ),
        },
        required=["jsonrpc"],
        description="JSON-RPC 2.0 response carrying either result or error.",
    ),
    "ApiManifest": _object(
        {
            "name": {"type": "string"},
            "contract_version": {"type": "string"},
            "contract_hash": {"type": "string"},
            "openapi_url": {"type": "string"},
            "markdown_url": {"type": "string"},
            "agent_doc": {"type": "string"},
            "endpoints": {"type": "array", "items": {"type": "object"}},
            "schemas": {"type": "object"},
        },
        required=["contract_version", "contract_hash", "endpoints"],
    ),
    "Account": _object(
        {
            "source": {"type": "string", "default": "telegram"},
            "account_id": {"type": "string"},
            "display_name": {"type": "string", "nullable": True},
            "kind": {"type": "string", "nullable": True},
            "auth_state": {"type": "string", "nullable": True},
            "phone": {"type": "string", "nullable": True},
            "session_name": {"type": "string", "nullable": True},
            "session_dir": {"type": "string", "nullable": True},
            "last_error": {"type": "string", "nullable": True},
            "updated_at": {"type": "string", "nullable": True},
            "auth_updated_at": {"type": "string", "nullable": True},
            "raw_json": {"type": "object", "nullable": True},
        },
        required=["source", "account_id"],
    ),
    "AccountInput": _object(
        {
            "source": {"type": "string", "default": "telegram"},
            "account_id": {"type": "string"},
            "display_name": {"type": "string"},
            "kind": {"type": "string", "default": "telegram"},
            "auth_state": {"type": "string", "default": "pending_auth"},
            "phone": {"type": "string"},
            "session_name": {"type": "string"},
            "session_dir": {"type": "string"},
        },
        required=["account_id"],
    ),
    "AccountAuthInput": _object(
        {
            "source": {"type": "string", "default": "telegram"},
            "account_id": {"type": "string"},
            "auth_state": {"type": "string"},
            "status": {"type": "string"},
            "phone": {"type": "string", "nullable": True},
            "session_name": {"type": "string", "nullable": True},
            "session_dir": {"type": "string", "nullable": True},
            "last_error": {"type": "string", "nullable": True},
        },
        required=["account_id"],
    ),
    "AuthStatusInput": _object(
        {
            "source": {"type": "string", "default": "telegram"},
            "account_id": {"type": "string"},
        },
        required=["account_id"],
    ),
    "RequestCodeInput": _object(
        {
            "source": {"type": "string", "default": "telegram"},
            "account_id": {"type": "string"},
            "phone": {"type": "string"},
        },
        required=["account_id", "phone"],
    ),
    "SubmitCodeInput": _object(
        {
            "source": {"type": "string", "default": "telegram"},
            "account_id": {"type": "string"},
            "phone": {"type": "string"},
            "code": {"type": "string"},
            "password": {"type": "string"},
        },
        required=["account_id", "phone", "code"],
    ),
    "AuthResult": _object(
        {
            "account_id": {"type": "string"},
            "authorized": {"type": "boolean"},
            "auth_state": {"type": "string"},
            "phone": {"type": "string", "nullable": True},
            "message": {"type": "string", "nullable": True},
            "requires_password": {"type": "boolean"},
            "phone_code_hash": {"type": "string", "nullable": True},
        },
    ),
    "Origin": _object(
        {
            "source": {"type": "string"},
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "topic_id": {"type": "integer", "default": 0},
            "origin_type": {"type": "string"},
            "parent_origin_id": {"type": "integer", "nullable": True},
            "title": {"type": "string", "nullable": True},
            "username": {"type": "string", "nullable": True},
            "is_forum": {"type": "boolean"},
            "important": {"type": "boolean"},
            "archived_at": {"type": "string", "nullable": True},
            "last_message_at": {"type": "string", "nullable": True},
            "discovered_at": {"type": "string", "nullable": True},
            "updated_at": {"type": "string", "nullable": True},
            "parent_title": {"type": "string", "nullable": True},
            "backup_policy": {"$ref": "#/components/schemas/OriginBackupPolicy", "nullable": True},
            "effective_backup_policy": {"$ref": "#/components/schemas/OriginBackupPolicy"},
            "policy_source": {"type": "string", "enum": ["self", "parent", "archived", "none"]},
            "raw_json": {"type": "object", "nullable": True},
        },
        required=["source", "account_id", "origin_id", "topic_id", "origin_type"],
    ),
    "OriginInput": _object(
        {
            "source": {"type": "string", "default": "telegram"},
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "topic_id": {"type": "integer", "default": 0},
            "origin_type": {"type": "string"},
            "parent_origin_id": {"type": "integer"},
            "title": {"type": "string"},
            "username": {"type": "string"},
            "is_forum": {"type": "boolean", "default": False},
            "important": {"type": "boolean", "default": False},
            "last_message_at": {"type": "string"},
        },
        required=["account_id", "origin_id", "origin_type"],
    ),
    "OriginImportantInput": _object(
        {
            "source": {"type": "string", "default": "telegram"},
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "topic_id": {"type": "integer", "default": 0},
            "important": {"type": "boolean", "default": True},
        },
        required=["account_id", "origin_id"],
    ),
    "OriginArchiveInput": _object(
        {
            "source": {"type": "string", "default": "telegram"},
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "topic_id": {"type": "integer", "default": 0},
            "archived": {"type": "boolean", "default": True},
        },
        required=["account_id", "origin_id"],
    ),
    "OriginBackupPolicy": _object(
        {
            "enabled": {"type": "boolean"},
            "capture_text": {"type": "boolean"},
            "capture_media_metadata": {"type": "boolean"},
            "download_media": {"type": "boolean"},
            "download_stickers": {
                "type": "boolean",
                "description": (
                    "Download sticker and custom-emoji document files independently of download_media; "
                    "their emoji text is always archived."
                ),
            },
            "tags": {"type": "string", "nullable": True},
            "updated_at": {"type": "string", "nullable": True},
        },
        required=["enabled", "capture_text", "capture_media_metadata", "download_media", "download_stickers"],
    ),
    "BackupPolicy": _object(
        {
            "source": {"type": "string"},
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "topic_id": {"type": "integer", "default": 0},
            "enabled": {"type": "boolean"},
            "capture_text": {"type": "boolean"},
            "capture_media_metadata": {"type": "boolean"},
            "download_media": {"type": "boolean"},
            "download_stickers": {
                "type": "boolean",
                "description": (
                    "Download sticker and custom-emoji document files independently of download_media; "
                    "their emoji text is always archived."
                ),
            },
            "tags": {"type": "string", "nullable": True},
            "updated_at": {"type": "string", "nullable": True},
        },
        required=["source", "account_id", "origin_id", "topic_id"],
    ),
    "BackupPolicyInput": _object(
        {
            "source": {"type": "string", "default": "telegram"},
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "topic_id": {"type": "integer", "default": 0},
            "enabled": {"type": "boolean", "default": False},
            "capture_text": {"type": "boolean", "default": True},
            "capture_media_metadata": {"type": "boolean", "default": True},
            "download_media": {"type": "boolean", "default": False},
            "download_stickers": {
                "type": "boolean",
                "default": False,
                "description": (
                    "Download sticker and custom-emoji document files independently of download_media; "
                    "their emoji text is always archived."
                ),
            },
            "tags": {"type": "string", "nullable": True},
        },
        required=["account_id", "origin_id"],
    ),
    "BackupPolicyPatchInput": _object(
        {
            "source": {"type": "string", "default": "telegram"},
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "topic_id": {"type": "integer", "default": 0},
            "enabled": {"type": "boolean"},
            "capture_text": {"type": "boolean"},
            "capture_media_metadata": {"type": "boolean"},
            "download_media": {"type": "boolean"},
            "download_stickers": {
                "type": "boolean",
                "description": (
                    "Download sticker and custom-emoji document files independently of download_media; "
                    "their emoji text is always archived."
                ),
            },
            "tags": {"type": "string", "nullable": True},
        },
        required=["account_id", "origin_id"],
    ),
    "Participant": _object(
        {
            "source": {"type": "string"},
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "user_id": {"type": "integer"},
            "username": {"type": "string", "nullable": True},
            "display_name": {"type": "string", "nullable": True},
            "is_bot": {"type": "boolean"},
            "role": {"type": "string", "nullable": True},
            "last_seen_at": {"type": "string", "nullable": True},
            "updated_at": {"type": "string", "nullable": True},
            "raw_json": {"type": "object", "nullable": True},
        },
        required=["source", "account_id", "origin_id", "user_id"],
    ),
    "ParticipantInput": _object(
        {
            "source": {"type": "string", "default": "telegram"},
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "user_id": {"type": "integer"},
            "username": {"type": "string"},
            "display_name": {"type": "string"},
            "is_bot": {"type": "boolean", "default": False},
            "role": {"type": "string"},
            "last_seen_at": {"type": "string"},
        },
        required=["account_id", "origin_id", "user_id"],
    ),
    "ParticipantRefreshInput": _object(
        {
            "source": {"type": "string", "default": "telegram"},
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "limit": {"type": "integer", "default": 500},
        },
        required=["account_id", "origin_id"],
    ),
    "DiscoveryInput": _object(
        {
            "source": {"type": "string", "default": "telegram"},
            "account_id": {"type": "string"},
            "include_topics": {"type": "boolean", "default": True},
            "include_private": {"type": "boolean", "default": False},
            "topic_limit": {"type": "integer", "default": 100},
        },
        required=["account_id"],
    ),
    "DiscoveryResult": _object(
        {
            "account_id": {"type": "string"},
            "authorized": {"type": "boolean"},
            "status": {"type": "string"},
            "origins": {"type": "integer"},
            "topics": {"type": "integer"},
            "private_skipped": {"type": "integer"},
            "errors": {"type": "array", "items": {"type": "object"}},
            "topics_truncated": {"type": "boolean"},
            "topic_limit": {"type": "integer"},
            "include_private": {"type": "boolean"},
        },
    ),
    "ParticipantRefreshResult": _object(
        {
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "authorized": {"type": "boolean"},
            "status": {"type": "string"},
            "participants": {"type": "integer"},
            "errors": {"type": "array", "items": {"type": "object"}},
            "participants_truncated": {"type": "boolean"},
            "limit": {"type": "integer"},
        },
    ),
    "CaptureCursor": _object(
        {
            "source": {"type": "string"},
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "topic_id": {"type": "integer"},
            "last_message_id": {"type": "integer"},
            "history_scanned_through_id": {"type": "integer"},
            "observed_max_message_id": {"type": "integer"},
            "last_message_at": {"type": "string", "nullable": True},
            "last_backfill_at": {"type": "string", "nullable": True},
            "backfill_head_message_id": {"type": "integer", "nullable": True},
            "backfill_status": {"type": "string", "nullable": True},
            "backfill_error": {"type": "string", "nullable": True},
            "backfill_count": {"type": "integer", "nullable": True},
            "updated_at": {"type": "string", "nullable": True},
            "origin_title": {"type": "string", "nullable": True},
            "raw_json": {"type": "object", "nullable": True},
        },
        required=["source", "account_id", "origin_id", "topic_id"],
    ),
    "OperationEvent": _object(
        {
            "id": {"type": "integer"},
            "source": {"type": "string"},
            "account_id": {"type": "string"},
            "operation": {"type": "string"},
            "status": {"type": "string"},
            "subject_type": {"type": "string", "nullable": True},
            "subject_id": {"type": "string", "nullable": True},
            "error_code": {"type": "string", "nullable": True},
            "message": {"type": "string", "nullable": True},
            "retry_after": {"type": "integer", "nullable": True},
            "occurred_at": {"type": "string", "nullable": True},
            "error": {"type": "object"},
            "error_type": {"type": "string", "nullable": True},
            "auth_state": {"type": "string", "nullable": True},
            "subject": {"type": "object"},
            "subject_label": {"type": "string", "nullable": True},
            "raw_json": {"type": "object", "nullable": True},
        },
        required=["id", "source", "account_id", "operation", "status"],
    ),
    "OperationEventDeleteInput": _object(
        {
            "id": {"type": "integer"},
            "ids": {"type": "array", "items": {"type": "integer"}},
        },
    ),
    "OperationEventDeleteResult": _object(
        {
            "ids": {"type": "array", "items": {"type": "integer"}},
            "deleted": {"type": "integer"},
        },
        required=["ids", "deleted"],
    ),
    "Chat": _object(
        {
            "source": {"type": "string"},
            "account_id": {"type": "string"},
            "chat_id": {"type": "integer"},
            "title": {"type": "string", "nullable": True},
            "username": {"type": "string", "nullable": True},
            "kind": {"type": "string", "nullable": True},
            "updated_at": {"type": "string", "nullable": True},
            "raw_json": {"type": "object", "nullable": True},
        },
        required=["source", "account_id", "chat_id"],
    ),
    "Message": _object(
        {
            "event_seq": {"type": "integer"},
            "source": {"type": "string"},
            "account_id": {"type": "string"},
            "chat_id": {"type": "integer"},
            "message_id": {"type": "integer"},
            "topic_id": {"type": "integer", "nullable": True},
            "sender_id": {"type": "integer", "nullable": True},
            "sender_name": {"type": "string", "nullable": True},
            "sender_username": {"type": "string", "nullable": True},
            "sent_at": {"type": "string"},
            "edited_at": {"type": "string", "nullable": True},
            "ingested_at": {"type": "string", "nullable": True},
            "deleted_at": {"type": "string", "nullable": True},
            "text": {"type": "string", "nullable": True},
            "has_media": {"type": "boolean"},
            "media_kind": {"type": "string", "nullable": True},
            "media_count": {"type": "integer"},
            "media_files": _array("MediaFile"),
            "chat_title": {"type": "string", "nullable": True},
            "origin_title": {"type": "string", "nullable": True},
            "raw_json": {"type": "object", "nullable": True},
        },
        required=["source", "account_id", "chat_id", "message_id"],
    ),
    "Event": _object(
        {
            "seq": {"type": "integer"},
            "source": {"type": "string"},
            "account_id": {"type": "string"},
            "event_type": {"type": "string"},
            "chat_id": {"type": "integer"},
            "message_id": {"type": "integer"},
            "event_at": {"type": "string"},
            "payload_json": {
                "type": "object",
                "nullable": True,
                "description": "Compact compatibility summary of the message's latest state transition.",
            },
        },
        required=["seq", "source", "account_id", "event_type"],
        description="Latest per-message state transition projected at its current monotonic event sequence.",
    ),
    "MediaFile": _object(
        {
            "source": {"type": "string"},
            "account_id": {"type": "string"},
            "chat_id": {"type": "integer"},
            "message_id": {"type": "integer"},
            "file_index": {"type": "integer"},
            "file_path": {"type": "string"},
            "filename": {
                "type": "string",
                "description": "Lexical basename of file_path; resolving it never probes the local filesystem.",
            },
            "file_extension": {
                "type": "string",
                "description": "Case-folded final filename extension without a leading dot, or an empty string.",
            },
            "media_type": {
                "type": "string",
                "enum": list(MEDIA_TYPES),
                "description": "Normalized media classification shared with server-side filtering.",
            },
            "media_kind": {"type": "string", "nullable": True},
            "mime_type": {"type": "string", "nullable": True},
            "file_size": {"type": "integer", "nullable": True},
            "downloaded_at": {"type": "string", "nullable": True},
            "chat_title": {"type": "string", "nullable": True},
            "origin_title": {"type": "string", "nullable": True},
            "content_type": {"type": "string"},
            "preview_kind": {"type": "string"},
            "access_url": {"type": "string"},
            "download_url": {"type": "string"},
            "raw_json": {"type": "object", "nullable": True},
        },
        required=[
            "source",
            "account_id",
            "chat_id",
            "message_id",
            "file_index",
            "filename",
            "file_extension",
            "media_type",
        ],
    ),
    "DailySummaryDelivery": _object(
        {
            "enabled": {"type": "boolean"},
            "account_id": {"type": "string", "nullable": True},
            "origin_id": {"type": "integer", "nullable": True},
            "topic_id": {"type": "integer", "default": 0},
            "source": {"type": "string", "enum": ["config", "database"]},
            "updated_at": {"type": "string", "nullable": True},
        },
        required=["enabled", "account_id", "origin_id", "topic_id", "source"],
    ),
    "DailySummaryDeliveryInput": _object(
        {
            "enabled": {"type": "boolean", "default": False},
            "account_id": {"type": "string", "nullable": True},
            "origin_id": {"type": "integer", "nullable": True},
            "topic_id": {"type": "integer", "default": 0},
        },
        additional_properties=False,
    ),
    "DailyPackageSchedule": _object(
        {
            "enabled": {"type": "boolean"},
            "time_of_day": {"type": "string"},
            "timezone": {"type": "string"},
            "scope": {"type": "object"},
            "delivery": {"$ref": "#/components/schemas/DailySummaryDelivery"},
            "system_manager": {"type": "string"},
            "installed": {"type": "boolean"},
            "last_installed_at": {"type": "string", "nullable": True},
            "last_error": {"type": "string", "nullable": True},
            "updated_at": {"type": "string", "nullable": True},
        },
        required=["enabled", "time_of_day", "timezone", "scope", "system_manager", "installed"],
    ),
    "DailyPackageScheduleInput": _object(
        {
            "enabled": {"type": "boolean", "default": False},
            "time_of_day": {"type": "string", "default": "08:00"},
            "timezone": {"type": "string", "default": DEFAULT_TIMEZONE},
            "scope": {"type": "object"},
            "delivery": {"$ref": "#/components/schemas/DailySummaryDeliveryInput"},
            "system_manager": {"type": "string", "default": "systemd-user"},
            "activate_systemd": {"type": "boolean", "default": False},
        },
        additional_properties=False,
    ),
    "DailyPackageRunInput": _object(
        {
            "date": {"type": "string"},
            "timezone": {"type": "string", "default": DEFAULT_TIMEZONE},
            "scope": {"type": "object"},
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "topic_id": {"type": "integer"},
            "tags": {"type": "string"},
            "tag_groups": {"type": "array", "items": {"type": "string"}},
        },
    ),
    "DailyPackageRun": _object(
        {
            "run_id": {"type": "string"},
            "status": {"type": "string"},
            "date": {"type": "string"},
            "timezone": {"type": "string"},
            "scope": {"type": "object"},
            "output_dir": {"type": "string", "nullable": True},
            "package_json_path": {"type": "string", "nullable": True},
            "package_md_path": {"type": "string", "nullable": True},
            "origin_count": {"type": "integer"},
            "message_count": {"type": "integer"},
            "media_count": {"type": "integer"},
            "important_origin_count": {"type": "integer"},
            "progress_total": {"type": "integer"},
            "progress_current": {"type": "integer"},
            "progress_label": {"type": "string", "nullable": True},
            "progress": {"type": "object"},
            "error": {"type": "string", "nullable": True},
            "started_at": {"type": "string", "nullable": True},
            "finished_at": {"type": "string", "nullable": True},
        },
        required=["run_id", "status", "date", "timezone"],
    ),
    "DailySummaryRunInput": _object(
        {
            "package_run_id": {"type": "string"},
            "date": {"type": "string"},
            "timezone": {"type": "string", "default": DEFAULT_TIMEZONE},
            "scope": {"type": "object"},
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "topic_id": {"type": "integer"},
            "tags": {"type": "string"},
            "tag_groups": {"type": "array", "items": {"type": "string"}},
            "background": {"type": "boolean", "default": True},
            "force": {"type": "boolean", "default": False},
        },
    ),
    "DailySummaryRun": _object(
        {
            "run_id": {"type": "string"},
            "status": {"type": "string"},
            "package_run_id": {"type": "string", "nullable": True},
            "date": {"type": "string", "nullable": True},
            "timezone": {"type": "string", "nullable": True},
            "scope": {"type": "object"},
            "output_dir": {"type": "string", "nullable": True},
            "summary_path": {"type": "string", "nullable": True},
            "provider": {"type": "string", "nullable": True},
            "origin_count": {"type": "integer"},
            "group_count": {"type": "integer"},
            "image_count": {"type": "integer"},
            "progress_total": {"type": "integer"},
            "progress_current": {"type": "integer"},
            "progress_label": {"type": "string", "nullable": True},
            "progress": {"type": "object"},
            "error": {"type": "string", "nullable": True},
            "started_at": {"type": "string", "nullable": True},
            "finished_at": {"type": "string", "nullable": True},
        },
        required=["run_id", "status"],
    ),
    "DailySummaryJob": _object(
        {
            "job_id": {"type": "string"},
            "status": {"type": "string"},
            "date": {"type": "string", "nullable": True},
            "timezone": {"type": "string", "nullable": True},
            "scope": {"type": "object"},
            "package_run_id": {"type": "string", "nullable": True},
            "summary_run_id": {"type": "string", "nullable": True},
            "provider": {"type": "string", "nullable": True},
            "progress_total": {"type": "integer"},
            "progress_current": {"type": "integer"},
            "progress_label": {"type": "string", "nullable": True},
            "progress": {"type": "object"},
            "request": {"type": "object"},
            "dedupe_key": {"type": "string", "nullable": True},
            "worker_id": {"type": "string", "nullable": True},
            "lease_until": {"type": "string", "nullable": True},
            "heartbeat_at": {"type": "string", "nullable": True},
            "attempt": {"type": "integer"},
            "retry_at": {"type": "string", "nullable": True},
            "retry_count": {"type": "integer"},
            "cancel_requested_at": {"type": "string", "nullable": True},
            "error": {"type": "string", "nullable": True},
            "started_at": {"type": "string", "nullable": True},
            "finished_at": {"type": "string", "nullable": True},
            "updated_at": {"type": "string", "nullable": True},
        },
        required=["job_id", "status"],
    ),
    "DailySummaryJobCancelInput": _object(
        {
            "job_id": {"type": "string"},
        },
        required=["job_id"],
    ),
    "DailySummaryRecord": _object(
        {
            "summary_id": {"type": "string"},
            "run_id": {"type": "string"},
            "package_run_id": {"type": "string", "nullable": True},
            "date": {"type": "string", "nullable": True},
            "timezone": {"type": "string", "nullable": True},
            "scope": {"type": "object"},
            "tags": {"type": "array", "items": {"type": "string"}},
            "tags_csv": {"type": "string", "nullable": True},
            "important": {"type": "boolean"},
            "record_type": {"type": "string"},
            "provider": {"type": "string", "nullable": True},
            "title": {"type": "string", "nullable": True},
            "content_preview": {"type": "string"},
            "content_md": {"type": "string"},
            "content_json": {"type": "object", "nullable": True},
            "summary_path": {"type": "string", "nullable": True},
            "origin_count": {"type": "integer"},
            "group_count": {"type": "integer"},
            "image_count": {"type": "integer"},
            "content_length": {"type": "integer"},
            "deleted": {"type": "boolean"},
            "deleted_at": {"type": "string", "nullable": True},
            "created_at": {"type": "string"},
            "updated_at": {"type": "string"},
        },
        required=["summary_id", "run_id", "record_type", "content_preview"],
    ),
    "DailyMessagePoint": _object(
        {
            "point_id": {"type": "string"},
            "run_id": {"type": "string"},
            "package_run_id": {"type": "string"},
            "date": {"type": "string"},
            "timezone": {"type": "string"},
            "source": {"type": "string"},
            "account_id": {"type": "string"},
            "origin_id": {"type": "integer"},
            "topic_id": {"type": "integer"},
            "origin_title": {"type": "string", "nullable": True},
            "message_id": {"type": "integer", "nullable": True},
            "occurred_at": {"type": "string"},
            "tags": {"type": "array", "items": {"type": "string"}},
            "tags_csv": {"type": "string", "nullable": True},
            "content": {"type": "string"},
            "telegram_deeplink": {"type": "string", "nullable": True},
            "permalink": {"type": "string", "nullable": True},
            "importance_score": {"type": "integer", "minimum": 1, "maximum": 5},
            "importance_reason": {"type": "string", "nullable": True},
            "origin_important": {"type": "boolean"},
            "source_refs": {
                "type": "array",
                "items": {"oneOf": [{"type": "string"}, {"type": "object"}]},
            },
            "provider": {"type": "string", "nullable": True},
            "run_status": {"type": "string", "nullable": True},
            "job_status": {"type": "string", "nullable": True},
            "created_at": {"type": "string"},
            "updated_at": {"type": "string"},
        },
        required=[
            "point_id",
            "run_id",
            "package_run_id",
            "date",
            "timezone",
            "source",
            "account_id",
            "origin_id",
            "topic_id",
            "occurred_at",
            "tags",
            "content",
            "importance_score",
            "origin_important",
            "source_refs",
        ],
    ),
    "DailySummaryRecordDeleteInput": _object(
        {
            "summary_id": {"type": "string"},
            "summary_ids": {"type": "array", "items": {"type": "string"}},
            "ids": {"type": "array", "items": {"type": "string"}},
            "deleted": {"type": "boolean", "default": True},
        },
    ),
    "DailySummaryRecordDeleteResponse": _item_response("DailySummaryRecordDeleteResult"),
    "DailySummaryRecordDeleteResult": _object(
        {
            "summary_ids": {"type": "array", "items": {"type": "string"}},
            "deleted": {"type": "boolean"},
            "changed_rows": {"type": "integer"},
        },
        required=["summary_ids", "deleted", "changed_rows"],
    ),
    "AccountListResponse": _items_response("Account"),
    "OriginListResponse": _items_response("Origin"),
    "BackupPolicyListResponse": _items_response("BackupPolicy"),
    "ParticipantListResponse": _items_response("Participant"),
    "CaptureCursorListResponse": _items_response("CaptureCursor"),
    "OperationEventListResponse": _items_response("OperationEvent"),
    "DailySummaryDeliveryResponse": _item_response("DailySummaryDelivery"),
    "DailyPackageScheduleResponse": _item_response("DailyPackageSchedule"),
    "DailyPackageRunListResponse": _items_response("DailyPackageRun"),
    "DailyPackageRunResponse": _item_response("DailyPackageRun"),
    "DailySummaryRunListResponse": _items_response("DailySummaryRun"),
    "DailySummaryRunResponse": _item_response("DailySummaryRun"),
    "DailySummarySubmitResponse": _object(
        {
            "item": {
                "oneOf": [
                    {"$ref": "#/components/schemas/DailySummaryRun"},
                    {"$ref": "#/components/schemas/DailySummaryJob"},
                ]
            }
        },
        required=["item"],
    ),
    "DailySummaryJobListResponse": _items_response("DailySummaryJob"),
    "DailySummaryJobResponse": _item_response("DailySummaryJob"),
    "DailySummaryRecordListResponse": _items_response("DailySummaryRecord"),
    "DailySummaryRecordResponse": _item_response("DailySummaryRecord"),
    "DailyMessagePointListResponse": _items_response("DailyMessagePoint"),
    "DailyMessagePointResponse": _item_response("DailyMessagePoint"),
    "ChatListResponse": _items_response("Chat"),
    "MediaFileListResponse": _items_response("MediaFile"),
    "EventPage": _page_response("Event"),
    "MessagePage": _page_response("Message"),
    "MessageListResponse": _items_response("Message"),
    "AccountItemResponse": _item_response("Account"),
    "OriginItemResponse": _item_response("Origin"),
    "BackupPolicyItemResponse": _item_response("BackupPolicy"),
    "ParticipantItemResponse": _item_response("Participant"),
    "AuthResultResponse": _item_response("AuthResult"),
    "DiscoveryResultResponse": _item_response("DiscoveryResult"),
    "ParticipantRefreshResultResponse": _item_response("ParticipantRefreshResult"),
    "OperationEventDeleteResponse": _object(
        {"item": {"$ref": "#/components/schemas/OperationEventDeleteResult"}},
        required=["item"],
    ),
    "AccountDeleteResponse": _object(
        {
            "item": _delete_response(
                {
                    "source": {"type": "string"},
                    "account_id": {"type": "string"},
                }
            )
        },
        required=["item"],
    ),
    "OriginDeleteResponse": _object(
        {
            "item": _delete_response(
                {
                    "source": {"type": "string"},
                    "account_id": {"type": "string"},
                    "origin_id": {"type": "integer"},
                    "topic_id": {"type": "integer"},
                }
            )
        },
        required=["item"],
    ),
    "OriginArchiveResponse": _object(
        {
            "item": _object(
                {
                    "source": {"type": "string"},
                    "account_id": {"type": "string"},
                    "origin_id": {"type": "integer"},
                    "topic_id": {"type": "integer"},
                    "archived": {"type": "boolean"},
                    "changed_rows": {"type": "integer"},
                }
            )
        },
        required=["item"],
    ),
    "BackupPolicyDeleteResponse": _object(
        {
            "item": _delete_response(
                {
                    "source": {"type": "string"},
                    "account_id": {"type": "string"},
                    "origin_id": {"type": "integer"},
                    "topic_id": {"type": "integer"},
                }
            )
        },
        required=["item"],
    ),
    "ParticipantDeleteResponse": _object(
        {
            "item": _delete_response(
                {
                    "source": {"type": "string"},
                    "account_id": {"type": "string"},
                    "origin_id": {"type": "integer"},
                    "user_id": {"type": "integer"},
                }
            )
        },
        required=["item"],
    ),
}
