from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from typing import Any

from tele_mess_core.media import MEDIA_TYPES
from tele_mess_core.models import DEFAULT_TIMEZONE
from tele_mess_core.server.contracts_docs import (
    _markdown_endpoint,
    _openapi_operation,
    _openapi_param,
    _openapi_responses,
    _schema_type,
    _to_openapi_31_schema,
    agent_markdown_document,
    markdown_document,
    openapi_document,
    openapi_json,
)
from tele_mess_core.server.contracts_schemas import (
    SCHEMAS,
    _array,
    _delete_response,
    _item_response,
    _items_response,
    _object,
    _page_response,
)


API_CONTRACT_VERSION = "2026-12-18.1"
API_MANIFEST_PATH = "/manage/api-manifest"
MCP_PATH = "/mcp"
OPENAPI_PATH = "/openapi.json"
MARKDOWN_API_DOC_PATH = "/docs/api.md"


@dataclass(frozen=True, slots=True)
class ApiParam:
    name: str
    type: str = "string"
    required: bool = False
    description: str = ""
    default: Any | None = None
    enum: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ApiEndpoint:
    method: str
    path: str
    tag: str
    summary: str
    auth: bool = True
    query: tuple[ApiParam, ...] = ()
    body_schema: str | None = None
    response_schema: str | None = None
    response_content_type: str = "application/json"
    status: int = 200
    notes: str = ""
    operation_id: str | None = None

    def id(self) -> str:
        if self.operation_id:
            return self.operation_id
        cleaned = self.path.strip("/").replace("/", "_").replace("-", "_") or "root"
        return f"{self.method.lower()}_{cleaned}"


COMMON_ACCOUNT_PARAM = ApiParam("account_id", description="Local Telegram account ID.")
COMMON_LIMIT_PARAM = ApiParam("limit", "integer", default=500, description="Maximum rows to return.")


API_ENDPOINTS: tuple[ApiEndpoint, ...] = (
    ApiEndpoint("GET", "/", "console", "Serve the built-in management console.", auth=False, response_content_type="text/html"),
    ApiEndpoint("GET", "/console", "console", "Serve the built-in management console.", auth=False, response_content_type="text/html"),
    ApiEndpoint("GET", OPENAPI_PATH, "docs", "Return the current OpenAPI document.", auth=False, response_schema=None),
    ApiEndpoint("GET", MARKDOWN_API_DOC_PATH, "docs", "Return the generated Markdown API reference.", auth=False, response_content_type="text/markdown"),
    ApiEndpoint("GET", "/healthz", "sync", "Return health and archive state.", response_schema="HealthResponse"),
    ApiEndpoint("GET", "/sync/state", "sync", "Return archive sync state.", response_schema="StateResponse"),
    ApiEndpoint(
        "GET",
        "/sync/events",
        "sync",
        "Return latest per-message state transition events after a cursor.",
        query=(
            ApiParam("after", "integer", default=0, description="Last consumed event sequence."),
            COMMON_LIMIT_PARAM,
        ),
        response_schema="EventPage",
        notes=(
            "Projects at most one latest state transition per archived message ordered by monotonic seq; "
            "intermediate per-message historical events are coalesced into the latest transition."
        ),
    ),
    ApiEndpoint(
        "GET",
        "/sync/messages",
        "sync",
        "Return message rows after a cursor or the latest messages.",
        query=(
            ApiParam("after", "integer", default=0, description="Last consumed event sequence."),
            COMMON_LIMIT_PARAM,
            ApiParam("latest", "boolean", default=False, description="Return latest messages instead of cursor page."),
            ApiParam("include_media", "boolean", default=False, description="Attach media_files to each message."),
        ),
        response_schema="MessagePage",
    ),
    ApiEndpoint("GET", "/sync/accounts", "sync", "Return archive account metadata.", response_schema="AccountListResponse"),
    ApiEndpoint("GET", "/sync/chats", "sync", "Return archived chat metadata.", response_schema="ChatListResponse"),
    ApiEndpoint(
        "GET",
        "/sync/search",
        "sync",
        "Search archived message text.",
        query=(
            ApiParam("q", description="Search text."),
            ApiParam("limit", "integer", default=50, description="Maximum messages to return."),
            ApiParam("include_media", "boolean", default=False, description="Attach media_files to each message."),
        ),
        response_schema="MessageListResponse",
    ),
    ApiEndpoint(
        "GET",
        "/sync/media-files",
        "sync",
        "Return downloaded media file records; filters use AND semantics before ordering and limit.",
        query=(
            COMMON_ACCOUNT_PARAM,
            ApiParam("chat_id", "integer", description="Filter to a Telegram chat or origin ID."),
            ApiParam("message_id", "integer", description="Filter to a message ID."),
            ApiParam(
                "filename_query",
                description="Case-insensitive substring filter against the lexical basename of file_path only.",
            ),
            ApiParam(
                "media_type",
                description=(
                    "Normalized type: image, video, text, audio, document, or other; "
                    "any other value returns 400."
                ),
                enum=MEDIA_TYPES,
            ),
            ApiParam(
                "file_extension",
                description="Case-insensitive exact extension filter; an optional leading dot is ignored.",
            ),
            COMMON_LIMIT_PARAM,
        ),
        response_schema="MediaFileListResponse",
    ),
    ApiEndpoint(
        "GET",
        "/sync/media-files/content",
        "sync",
        "Return the binary contents of a registered media file.",
        query=(
            ApiParam("source", default="telegram", description="Source system."),
            ApiParam("account_id", required=True, description="Local Telegram account ID."),
            ApiParam("chat_id", "integer", required=True, description="Telegram chat or origin ID."),
            ApiParam("message_id", "integer", required=True, description="Telegram message ID."),
            ApiParam("file_index", "integer", default=0, description="Media index on the message."),
        ),
        response_content_type="application/octet-stream",
    ),
    ApiEndpoint("GET", "/manage/capabilities", "management", "Return supported management capabilities.", response_schema="CapabilitiesResponse"),
    ApiEndpoint("GET", API_MANIFEST_PATH, "management", "Return the machine-readable API contract manifest.", response_schema="ApiManifest"),
    ApiEndpoint("GET", "/manage/accounts", "management", "List management account state.", response_schema="AccountListResponse"),
    ApiEndpoint("POST", "/manage/accounts", "management", "Create or update account metadata.", body_schema="AccountInput", response_schema="AccountItemResponse", status=201),
    ApiEndpoint("DELETE", "/manage/accounts", "management", "Delete management account metadata.", body_schema="AuthStatusInput", response_schema="AccountDeleteResponse"),
    ApiEndpoint(
        "POST",
        "/manage/accounts/auth",
        "management",
        "Create or replace account auth state.",
        body_schema="AccountAuthInput",
        response_schema="AccountItemResponse",
        notes="Omitted optional fields use creation defaults; null or empty strings clear nullable fields.",
    ),
    ApiEndpoint(
        "PATCH",
        "/manage/accounts/auth",
        "management",
        "Patch account auth state.",
        body_schema="AccountAuthInput",
        response_schema="AccountItemResponse",
        notes="Omitted auth fields retain their stored values; null or empty strings clear nullable fields.",
    ),
    ApiEndpoint("POST", "/manage/accounts/auth/status", "management", "Check live Telegram auth status.", body_schema="AuthStatusInput", response_schema="AuthResultResponse"),
    ApiEndpoint("POST", "/manage/accounts/auth/request-code", "management", "Request a Telegram login code.", body_schema="RequestCodeInput", response_schema="AuthResultResponse"),
    ApiEndpoint("POST", "/manage/accounts/auth/submit-code", "management", "Submit a Telegram login code and optional 2FA password.", body_schema="SubmitCodeInput", response_schema="AuthResultResponse"),
    ApiEndpoint(
        "GET",
        "/manage/origins",
        "management",
        "List known origins and topics.",
        query=(
            COMMON_ACCOUNT_PARAM,
            ApiParam("include_archived", "boolean", default=False, description="Include removed origins."),
        ),
        response_schema="OriginListResponse",
    ),
    ApiEndpoint("POST", "/manage/origins", "management", "Create or update origin metadata.", body_schema="OriginInput", response_schema="OriginItemResponse", status=201),
    ApiEndpoint("DELETE", "/manage/origins", "management", "Delete an origin and related management metadata.", body_schema="OriginArchiveInput", response_schema="OriginDeleteResponse"),
    ApiEndpoint("PATCH", "/manage/origins/archive", "management", "Archive or restore an origin.", body_schema="OriginArchiveInput", response_schema="OriginArchiveResponse"),
    ApiEndpoint("PATCH", "/manage/origins/important", "management", "Mark or unmark an origin as important.", body_schema="OriginImportantInput", response_schema="OriginItemResponse"),
    ApiEndpoint(
        "GET",
        "/manage/backup-policies",
        "management",
        "List origin backup policies.",
        query=(COMMON_ACCOUNT_PARAM,),
        response_schema="BackupPolicyListResponse",
    ),
    ApiEndpoint(
        "POST",
        "/manage/backup-policies",
        "management",
        "Create or update an origin backup policy.",
        body_schema="BackupPolicyInput",
        response_schema="BackupPolicyItemResponse",
        notes=(
            "Omitted policy fields use creation defaults; an existing download_stickers value is "
            "retained for compatibility with older clients. Null or an empty string clears tags."
        ),
    ),
    ApiEndpoint(
        "PATCH",
        "/manage/backup-policies",
        "management",
        "Patch an origin backup policy.",
        body_schema="BackupPolicyPatchInput",
        response_schema="BackupPolicyItemResponse",
        notes="Omitted policy fields retain their stored values; null or an empty string clears tags.",
    ),
    ApiEndpoint("DELETE", "/manage/backup-policies", "management", "Delete an origin backup policy.", body_schema="BackupPolicyInput", response_schema="BackupPolicyDeleteResponse"),
    ApiEndpoint(
        "GET",
        "/manage/participants",
        "management",
        "List participant profiles.",
        query=(
            COMMON_ACCOUNT_PARAM,
            ApiParam("origin_id", "integer", description="Filter to an origin."),
        ),
        response_schema="ParticipantListResponse",
    ),
    ApiEndpoint("POST", "/manage/participants", "management", "Create or update a participant profile.", body_schema="ParticipantInput", response_schema="ParticipantItemResponse", status=201),
    ApiEndpoint("DELETE", "/manage/participants", "management", "Delete a participant profile.", body_schema="ParticipantInput", response_schema="ParticipantDeleteResponse"),
    ApiEndpoint(
        "GET",
        "/manage/capture-cursors",
        "management",
        "List capture cursors.",
        query=(COMMON_ACCOUNT_PARAM,),
        response_schema="CaptureCursorListResponse",
    ),
    ApiEndpoint(
        "GET",
        "/manage/operation-events",
        "management",
        "List structured operation events.",
        query=(
            COMMON_ACCOUNT_PARAM,
            ApiParam("status", description="Filter by status, for example failed."),
            ApiParam("limit", "integer", default=100, description="Maximum events to return."),
        ),
        response_schema="OperationEventListResponse",
    ),
    ApiEndpoint("DELETE", "/manage/operation-events", "management", "Delete one or more operation events.", body_schema="OperationEventDeleteInput", response_schema="OperationEventDeleteResponse"),
    ApiEndpoint("GET", "/manage/daily-package-schedule", "management", "Return the daily package system schedule.", response_schema="DailyPackageScheduleResponse"),
    ApiEndpoint("PATCH", "/manage/daily-package-schedule", "management", "Update the daily package system schedule.", body_schema="DailyPackageScheduleInput", response_schema="DailyPackageScheduleResponse"),
    ApiEndpoint("GET", "/manage/daily-summary-delivery", "management", "Return the effective daily summary Telegram delivery target.", response_schema="DailySummaryDeliveryResponse"),
    ApiEndpoint("PATCH", "/manage/daily-summary-delivery", "management", "Persist the daily summary Telegram delivery target.", body_schema="DailySummaryDeliveryInput", response_schema="DailySummaryDeliveryResponse"),
    ApiEndpoint("POST", "/manage/daily-packages", "management", "Generate a daily package immediately.", body_schema="DailyPackageRunInput", response_schema="DailyPackageRunResponse", status=201),
    ApiEndpoint(
        "GET",
        "/manage/daily-package-runs",
        "management",
        "List daily package runs.",
        query=(
            ApiParam("status", description="Filter by run status."),
            COMMON_LIMIT_PARAM,
        ),
        response_schema="DailyPackageRunListResponse",
    ),
    ApiEndpoint(
        "GET",
        "/manage/daily-package-runs/content",
        "management",
        "Return daily package run content.",
        query=(
            ApiParam("run_id", required=True, description="Daily package run ID."),
            ApiParam("format", default="md", description="Content format: md or json."),
        ),
        response_schema=None,
        response_content_type="text/markdown",
    ),
    ApiEndpoint(
        "POST",
        "/manage/daily-summaries",
        "management",
        "Run or enqueue a daily summary.",
        body_schema="DailySummaryRunInput",
        response_schema="DailySummarySubmitResponse",
        status=201,
        notes="Returns a daily summary job when background=true, otherwise waits and returns the resulting summary run.",
    ),
    ApiEndpoint(
        "POST",
        "/manage/daily-summary-jobs",
        "management",
        "Start a background daily package and summary job.",
        body_schema="DailySummaryRunInput",
        response_schema="DailySummaryJobResponse",
        status=201,
    ),
    ApiEndpoint(
        "GET",
        "/manage/daily-summary-jobs",
        "management",
        "List background daily package and summary jobs.",
        query=(
            ApiParam("job_id", description="Filter by job ID."),
            ApiParam("status", description="Filter by job status."),
            COMMON_LIMIT_PARAM,
        ),
        response_schema="DailySummaryJobListResponse",
    ),
    ApiEndpoint(
        "PATCH",
        "/manage/daily-summary-jobs/cancel",
        "management",
        "Request cancellation of a running daily summary job.",
        body_schema="DailySummaryJobCancelInput",
        response_schema="DailySummaryJobResponse",
    ),
    ApiEndpoint(
        "GET",
        "/manage/daily-summary-runs",
        "management",
        "List daily summary runs.",
        query=(
            ApiParam("package_run_id", description="Filter by package run ID."),
            ApiParam("status", description="Filter by run status."),
            COMMON_LIMIT_PARAM,
        ),
        response_schema="DailySummaryRunListResponse",
    ),
    ApiEndpoint(
        "GET",
        "/manage/daily-summary-runs/content",
        "management",
        "Return daily summary run content.",
        query=(ApiParam("run_id", required=True, description="Daily summary run ID."),),
        response_schema=None,
        response_content_type="text/markdown",
    ),
    ApiEndpoint(
        "GET",
        "/manage/daily-summary-records",
        "management",
        "List stored daily summary contents.",
        query=(
            ApiParam("summary_id", description="Filter by summary content ID."),
            ApiParam("run_id", description="Filter by summary run ID."),
            ApiParam("package_run_id", description="Filter by package run ID."),
            ApiParam("date", description="Filter by local summary date."),
            ApiParam("date_from", description="Filter summaries on or after this local date."),
            ApiParam("date_to", description="Filter summaries on or before this local date."),
            ApiParam("provider", description="Filter by AI provider."),
            ApiParam("record_type", description="Filter by stored artifact type, such as important_daily or point_daily."),
            ApiParam("important", type="boolean", description="Filter summaries that include important origins."),
            ApiParam("tag", description="Required tag. Repeatable; all tags must match."),
            ApiParam("tags", description="Comma-separated required tags; all tags must match."),
            ApiParam("q", description="Filter by title or Markdown content substring."),
            ApiParam("include_deleted", type="boolean", default=False, description="Include soft-deleted summaries."),
            ApiParam("deleted", type="boolean", description="Filter by soft-deleted state."),
            ApiParam("include_content", type="boolean", default=False, description="Include full Markdown content in list items."),
            COMMON_LIMIT_PARAM,
        ),
        response_schema="DailySummaryRecordListResponse",
    ),
    ApiEndpoint(
        "GET",
        "/manage/daily-summary-records/item",
        "management",
        "Return one stored daily summary content record.",
        query=(
            ApiParam("summary_id", description="Summary content ID."),
            ApiParam("run_id", description="Summary run ID."),
            ApiParam("record_type", description="Stored artifact type when a run has multiple records."),
            ApiParam("include_deleted", type="boolean", default=False, description="Allow returning a soft-deleted record."),
        ),
        response_schema="DailySummaryRecordResponse",
    ),
    ApiEndpoint(
        "PATCH",
        "/manage/daily-summary-records",
        "management",
        "Soft-delete or restore one or more stored daily summary records.",
        body_schema="DailySummaryRecordDeleteInput",
        response_schema="DailySummaryRecordDeleteResponse",
    ),
    ApiEndpoint(
        "DELETE",
        "/manage/daily-summary-records",
        "management",
        "Soft-delete one or more stored daily summary records.",
        body_schema="DailySummaryRecordDeleteInput",
        response_schema="DailySummaryRecordDeleteResponse",
    ),
    ApiEndpoint(
        "GET",
        "/manage/daily-message-points",
        "management",
        "List stored daily message points.",
        query=(
            ApiParam("point_id", description="Filter by message point ID."),
            ApiParam("run_id", description="Filter by summary run ID."),
            ApiParam("package_run_id", description="Filter by package run ID."),
            ApiParam("date", description="Filter by local package date."),
            ApiParam("date_from", description="Filter points on or after this local date."),
            ApiParam("date_to", description="Filter points on or before this local date."),
            ApiParam("source", description="Filter by source system."),
            COMMON_ACCOUNT_PARAM,
            ApiParam("origin_id", "integer", description="Filter by Telegram origin ID."),
            ApiParam("topic_id", "integer", description="Filter by Telegram topic ID."),
            ApiParam("message_id", "integer", description="Filter by primary source message ID."),
            ApiParam("tag", description="Required tag. Repeatable; all tags must match."),
            ApiParam("tags", description="Comma-separated required tags; all tags must match."),
            ApiParam("importance_min", "integer", description="Minimum importance score from 1 to 5."),
            ApiParam("importance_max", "integer", description="Maximum importance score from 1 to 5."),
            ApiParam("origin_important", "boolean", description="Filter by the origin's important flag."),
            ApiParam("q", description="Filter by point content, origin title, or importance reason substring."),
            ApiParam(
                "include_incomplete",
                "boolean",
                default=False,
                description="Include points from running, failed, or canceled summary runs.",
            ),
            ApiParam("limit", "integer", default=100, description="Maximum message points to return."),
        ),
        response_schema="DailyMessagePointListResponse",
    ),
    ApiEndpoint(
        "GET",
        "/manage/daily-message-points/item",
        "management",
        "Return one stored daily message point.",
        query=(ApiParam("point_id", required=True, description="Message point ID."),),
        response_schema="DailyMessagePointResponse",
    ),
    ApiEndpoint("POST", "/manage/discover-origins", "management", "Discover Telegram dialogs and topics for an authenticated account.", body_schema="DiscoveryInput", response_schema="DiscoveryResultResponse"),
    ApiEndpoint("POST", "/manage/participants/refresh", "management", "Refresh participants for a Telegram origin.", body_schema="ParticipantRefreshInput", response_schema="ParticipantRefreshResultResponse"),
    ApiEndpoint(
        "POST",
        MCP_PATH,
        "mcp",
        "Serve the read-only Model Context Protocol tools over stateless Streamable HTTP.",
        body_schema="McpJsonRpcMessage",
        response_schema="McpJsonRpcResponse",
        notes=(
            "Accepts server.token or the MCP-only server.mcp_token. Handles initialize, ping, tools/list, and "
            "tools/call; notifications return 202 with no body. Responses are plain JSON without sessions or SSE."
        ),
    ),
)


def _contract_payload() -> dict[str, Any]:
    return {
        "version": API_CONTRACT_VERSION,
        "endpoints": [asdict(endpoint) for endpoint in API_ENDPOINTS],
        "schemas": SCHEMAS,
    }


def _contract_hash() -> str:
    body = json.dumps(_contract_payload(), sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(body.encode("utf-8")).hexdigest()[:16]


API_CONTRACT_HASH = _contract_hash()


def validate_request_payload(endpoint: ApiEndpoint, payload: dict[str, Any]) -> None:
    if endpoint.body_schema is None:
        return
    schema = SCHEMAS.get(endpoint.body_schema)
    if schema is None:
        raise RuntimeError(f"Unknown request schema: {endpoint.body_schema}")
    _validate_schema_value(payload, schema, "body")


def validate_query_params(endpoint: ApiEndpoint, params: dict[str, list[str]]) -> None:
    for item in endpoint.query:
        values = params.get(item.name)
        if item.required and (not values or not values[0]):
            raise ValueError(f"Missing required query parameter: {item.name}")
        if not values:
            continue
        for value in values:
            if item.type == "integer":
                try:
                    int(value)
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"Query parameter {item.name} must be an integer") from exc
            elif item.type == "boolean" and value.strip().lower() not in {
                "1",
                "0",
                "true",
                "false",
                "yes",
                "no",
                "on",
                "off",
            }:
                raise ValueError(f"Query parameter {item.name} must be a boolean")
            if item.enum and value not in item.enum:
                allowed = ", ".join(item.enum)
                raise ValueError(f"Query parameter {item.name} must be one of: {allowed}")


def parse_query_params(endpoint: ApiEndpoint, params: dict[str, list[str]]) -> dict[str, Any]:
    """Return every declared query parameter converted to its type, or its contract default when absent."""
    values: dict[str, Any] = {}
    for item in endpoint.query:
        raw = (params.get(item.name) or [""])[0]
        if raw == "":
            values[item.name] = item.default
        elif item.type == "integer":
            values[item.name] = int(raw)
        elif item.type == "boolean":
            values[item.name] = raw.strip().lower() in {"1", "true", "yes", "on"}
        else:
            values[item.name] = raw
    return values


def validate_schema_value(
    value: Any,
    schema: dict[str, Any],
    path: str,
    *,
    schemas: dict[str, Any] | None = None,
) -> None:
    """Validate a value against an inline schema with the request-body rules."""
    _validate_schema_value(value, schema, path, schemas=schemas or SCHEMAS)


def _validate_schema_value(
    value: Any,
    schema: dict[str, Any],
    path: str,
    *,
    schemas: dict[str, Any] = SCHEMAS,
) -> None:
    if value is None and schema.get("nullable"):
        return
    if "anyOf" in schema:
        errors: list[str] = []
        for branch in schema["anyOf"]:
            try:
                _validate_schema_value(value, branch, path, schemas=schemas)
                return
            except ValueError as exc:
                errors.append(str(exc))
        raise ValueError(errors[0] if errors else f"{path} did not match anyOf")
    reference = schema.get("$ref")
    if reference:
        name = str(reference).rsplit("/", 1)[-1]
        target = schemas.get(name)
        if target is None:
            raise RuntimeError(f"Unknown schema reference: {reference}")
        _validate_schema_value(value, target, path, schemas=schemas)
        return
    value_type = schema.get("type")
    if isinstance(value_type, list):
        if value is None:
            if "null" in value_type:
                return
            raise ValueError(f"{path} must be one of {value_type}")
        non_null_types = [item for item in value_type if item != "null"]
        last_error: ValueError | None = None
        for candidate_type in non_null_types:
            candidate_schema = {**schema, "type": candidate_type}
            try:
                _validate_schema_value(value, candidate_schema, path, schemas=schemas)
                return
            except ValueError as exc:
                last_error = exc
        if last_error is not None:
            raise last_error
        raise ValueError(f"{path} must be one of {value_type}")
    if value_type == "null":
        if value is not None:
            raise ValueError(f"{path} must be null")
    elif value_type == "object":
        if not isinstance(value, dict):
            raise ValueError(f"{path} must be an object")
        for key in schema.get("required") or []:
            if key not in value or value[key] is None or value[key] == "":
                raise ValueError(f"Missing required field: {path}.{key}")
        properties = schema.get("properties") or {}
        if schema.get("additionalProperties") is False:
            unknown = sorted(set(value) - set(properties))
            if unknown:
                raise ValueError(f"Unknown field: {path}.{unknown[0]}")
        for key, item in value.items():
            if key in properties:
                _validate_schema_value(item, properties[key], f"{path}.{key}", schemas=schemas)
    elif value_type == "array":
        if not isinstance(value, list):
            raise ValueError(f"{path} must be an array")
        item_schema = schema.get("items")
        if item_schema:
            for index, item in enumerate(value):
                _validate_schema_value(item, item_schema, f"{path}[{index}]", schemas=schemas)
    elif value_type == "string":
        if not isinstance(value, str):
            raise ValueError(f"{path} must be a string")
    elif value_type == "integer":
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"{path} must be an integer")
    elif value_type == "number":
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{path} must be a number")
    elif value_type == "boolean":
        if not isinstance(value, bool):
            raise ValueError(f"{path} must be a boolean")
    if "enum" in schema and value not in schema["enum"]:
        raise ValueError(f"{path} must be one of {schema['enum']}")


def api_manifest() -> dict[str, Any]:
    return {
        "name": "tele-mess-core",
        "contract_version": API_CONTRACT_VERSION,
        "contract_hash": API_CONTRACT_HASH,
        "openapi_url": OPENAPI_PATH,
        "markdown_url": MARKDOWN_API_DOC_PATH,
        "agent_doc": "AGENT.md",
        "endpoints": [_endpoint_manifest(endpoint) for endpoint in API_ENDPOINTS],
        "schemas": SCHEMAS,
    }


def _endpoint_manifest(endpoint: ApiEndpoint) -> dict[str, Any]:
    return {
        "method": endpoint.method,
        "path": endpoint.path,
        "tag": endpoint.tag,
        "summary": endpoint.summary,
        "auth": endpoint.auth,
        "query": [asdict(item) for item in endpoint.query],
        "body_schema": endpoint.body_schema,
        "response_schema": endpoint.response_schema,
        "response_content_type": endpoint.response_content_type,
        "status": endpoint.status,
        "operation_id": endpoint.id(),
        "notes": endpoint.notes,
    }
