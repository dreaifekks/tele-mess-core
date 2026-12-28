from __future__ import annotations

import asyncio
import hmac
import ipaddress
import json
import logging
import mimetypes
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, quote, urlencode, urlparse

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
from tele_mess_core.media import classify_media_type, media_file_extension, media_filename
from tele_mess_core.server.contracts import (
    API_ENDPOINTS,
    API_CONTRACT_HASH,
    API_CONTRACT_VERSION,
    API_MANIFEST_PATH,
    MARKDOWN_API_DOC_PATH,
    MCP_PATH,
    OPENAPI_PATH,
    api_manifest,
    markdown_document,
    openapi_document,
    parse_query_params,
    validate_query_params,
    validate_request_payload,
)
from tele_mess_core.server.console import console_html
from tele_mess_core.server.mcp import MCP_PROTOCOL_VERSIONS, MCP_TOOLS, handle_mcp_request
from tele_mess_core.telegram.runtime import TelegramOperationError

if TYPE_CHECKING:
    from tele_mess_core.config import AppConfig, TelegramAccountConfig
    from tele_mess_core.daily_jobs import DailyJobWorker
    from tele_mess_core.telegram.manager import TelegramRuntimeManager

from tele_mess_core.server.api_presenters import (
    _attach_message_media,
    _content_disposition,
    _media_access_url,
    _media_content_type,
    _media_preview_kind,
    _media_public_item,
    _operation_event_error,
    _operation_event_public_item,
    _operation_event_subject,
    _optional_int_value,
    _parse_message_subject_id,
    _safe_http_header_value,
)

MAX_JSON_BODY_BYTES = 1024 * 1024
ENDPOINTS_BY_ROUTE = {(endpoint.method, endpoint.path): endpoint for endpoint in API_ENDPOINTS}
METHODS_BY_PATH = {
    path: {endpoint.method for endpoint in API_ENDPOINTS if endpoint.path == path}
    for path in {endpoint.path for endpoint in API_ENDPOINTS}
}


class ApiError(Exception):
    def __init__(self, status: HTTPStatus, code: str, detail: str):
        super().__init__(detail)
        self.status = status
        self.code = code
        self.detail = detail


class SyncApiServer:
    def __init__(
        self,
        store: ArchiveStore,
        host: str,
        port: int,
        token: str = "",
        config: "AppConfig | None" = None,
        allow_unauthenticated_localhost: bool = False,
        telegram_runtime: "TelegramRuntimeManager | None" = None,
        daily_worker: "DailyJobWorker | None" = None,
        mcp_token: str = "",
    ):
        _validate_server_auth(host, token, allow_unauthenticated_localhost)
        self.store = store
        self.host = host
        self.port = port
        self.token = token
        self.mcp_token = mcp_token
        self.config = config
        self.telegram_runtime = telegram_runtime
        self.daily_worker = daily_worker
        self.logger = logging.getLogger(__name__)
        self._httpd: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._startup_event: threading.Event | None = None
        self._startup_error: BaseException | None = None
        self._stopped_event = threading.Event()

    def serve_forever(self) -> None:
        self._stopped_event.clear()
        try:
            handler = self._make_handler()
            self._httpd = ThreadingHTTPServer((self.host, self.port), handler)
            if self._startup_event:
                self._startup_event.set()
            self.logger.info("Sync API listening on http://%s:%s", self.host, self.port)
            self._httpd.serve_forever()
        finally:
            self._stopped_event.set()

    def start_background(self, startup_timeout: float = 5.0) -> None:
        startup_event = threading.Event()
        self._startup_event = startup_event
        self._startup_error = None

        def target() -> None:
            try:
                self.serve_forever()
            except BaseException as exc:
                self._startup_error = exc
                startup_event.set()
                self.logger.error("Sync API failed to start: %s", exc)
            finally:
                self._startup_event = None

        self._thread = threading.Thread(target=target, name="sync-api", daemon=False)
        self._thread.start()
        if not startup_event.wait(startup_timeout):
            raise RuntimeError("Sync API did not report startup before timeout")
        if self._startup_error is not None:
            raise RuntimeError(f"Sync API failed to start: {self._startup_error}") from self._startup_error

    def stop(self) -> None:
        if self._httpd:
            self._httpd.shutdown()
            self._httpd.server_close()
        if self._thread:
            self._thread.join(timeout=5)

    async def wait_stopped(self) -> None:
        await asyncio.to_thread(self._stopped_event.wait)

    def _make_handler(self) -> type[BaseHTTPRequestHandler]:
        store = self.store
        token = self.token
        mcp_token = self.mcp_token
        config = self.config
        telegram_runtime = self.telegram_runtime
        daily_worker = self.daily_worker

        class Handler(BaseHTTPRequestHandler):
            server_version = "tele-mess-core/0.3.7"

            def log_message(self, fmt: str, *args: Any) -> None:
                logging.getLogger("tele_mess_core.server").info(fmt, *args)

            def do_GET(self) -> None:
                self._handle("GET")

            def do_POST(self) -> None:
                self._handle("POST")

            def do_PATCH(self) -> None:
                self._handle("PATCH")

            def do_DELETE(self) -> None:
                self._handle("DELETE")

            def _handle(self, method: str) -> None:
                parsed = urlparse(self.path)
                params = parse_qs(parsed.query)
                endpoint = ENDPOINTS_BY_ROUTE.get((method, parsed.path))
                accepted_tokens = (token, mcp_token) if mcp_token and parsed.path == MCP_PATH else (token,)
                if (
                    token
                    and (endpoint is None or endpoint.auth)
                    and not any(self._authorized(item) for item in accepted_tokens)
                ):
                    self._json({"error": "unauthorized"}, status=HTTPStatus.UNAUTHORIZED)
                    return
                if endpoint is None:
                    status = HTTPStatus.METHOD_NOT_ALLOWED if parsed.path in METHODS_BY_PATH else HTTPStatus.NOT_FOUND
                    self._json(
                        {"error": "method_not_allowed" if status == HTTPStatus.METHOD_NOT_ALLOWED else "not_found"},
                        status=status,
                    )
                    return

                try:
                    validate_query_params(endpoint, params)
                    if parsed.path == MCP_PATH:
                        self._handle_mcp()
                    elif method == "GET":
                        self._handle_get(parsed.path, endpoint, params)
                    elif method in {"POST", "PATCH", "DELETE"}:
                        self._handle_write(method, parsed.path, endpoint)
                    else:
                        self._json({"error": "method_not_allowed"}, status=HTTPStatus.METHOD_NOT_ALLOWED)
                except ValueError as exc:
                    self._json({"error": "bad_request", "detail": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                except ApiError as exc:
                    self._json({"error": exc.code, "detail": exc.detail}, status=exc.status)
                except TelegramOperationError as exc:
                    self._json({"error": exc.code, "detail": exc.message, **exc.to_public_dict()}, status=exc.http_status)
                except Exception as exc:
                    logging.getLogger("tele_mess_core.server").exception("API request failed")
                    self._json({"error": "internal_error", "detail": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)
                finally:
                    store.close_thread_connection()

            def _handle_get(self, path: str, endpoint: Any, params: dict[str, list[str]]) -> None:
                query = parse_query_params(endpoint, params)
                if path == "/" or path == "/console":
                    self._html(console_html())
                elif path == OPENAPI_PATH:
                    self._json(openapi_document())
                elif path == MARKDOWN_API_DOC_PATH:
                    self._text(markdown_document(), content_type="text/markdown; charset=utf-8")
                elif path == "/healthz":
                    self._json({"ok": True, **store.state()})
                elif path == "/sync/state":
                    self._json(store.state())
                elif path == "/sync/events":
                    self._json(store.list_events(after=query["after"], limit=query["limit"]))
                elif path == "/sync/messages":
                    include_media = query["include_media"]
                    if query["latest"]:
                        payload = store.list_latest_messages(limit=query["limit"])
                    else:
                        payload = store.list_messages_after(
                            after_event_seq=query["after"],
                            limit=query["limit"],
                        )
                    if include_media:
                        _attach_message_media(store, payload)
                    self._json(payload)
                elif path == "/sync/chats":
                    self._json({"items": store.list_chats()})
                elif path == "/sync/accounts":
                    self._json({"items": store.list_accounts()})
                elif path == "/sync/search":
                    if not query["q"]:
                        self._json({"items": []})
                    else:
                        payload = {"items": store.search_messages(query["q"], limit=query["limit"])}
                        if query["include_media"]:
                            _attach_message_media(store, payload)
                        self._json(payload)
                elif path == "/sync/media-files/content":
                    item = store.get_media_file(
                        source=query["source"],
                        account_id=query["account_id"],
                        chat_id=query["chat_id"],
                        message_id=query["message_id"],
                        file_index=query["file_index"],
                    )
                    self._media_file(item)
                elif path == "/sync/media-files":
                    items = store.list_media_files(
                        account_id=query["account_id"],
                        chat_id=query["chat_id"],
                        message_id=query["message_id"],
                        limit=query["limit"],
                        filename_query=query["filename_query"],
                        media_type=query["media_type"],
                        file_extension=query["file_extension"],
                    )
                    self._json(
                        {
                            "items": [_media_public_item(item) for item in items]
                        }
                    )
                elif path == "/manage/capabilities":
                    self._json(_capabilities())
                elif path == API_MANIFEST_PATH:
                    self._json(api_manifest())
                elif path == "/manage/accounts":
                    self._json({"items": store.list_management_accounts()})
                elif path == "/manage/origins":
                    self._json(
                        {
                            "items": store.list_origins(
                                account_id=query["account_id"],
                                include_archived=query["include_archived"],
                            )
                        }
                    )
                elif path == "/manage/backup-policies":
                    self._json({"items": store.list_backup_policies(account_id=query["account_id"])})
                elif path == "/manage/participants":
                    self._json(
                        {
                            "items": store.list_participants(
                                account_id=query["account_id"],
                                origin_id=query["origin_id"],
                            )
                        }
                    )
                elif path == "/manage/capture-cursors":
                    self._json({"items": store.list_capture_cursors(account_id=query["account_id"])})
                elif path == "/manage/operation-events":
                    items = store.list_operation_events(
                        account_id=query["account_id"],
                        status=query["status"],
                        limit=query["limit"],
                    )
                    self._json(
                        {
                            "items": [_operation_event_public_item(item) for item in items]
                        }
                    )
                elif path == "/manage/daily-package-schedule":
                    self._json({"item": _daily_package_schedule_item(config, store)})
                elif path == "/manage/daily-summary-delivery":
                    self._json({"item": _daily_summary_delivery(config, store)})
                elif path == "/manage/daily-package-runs":
                    self._json(
                        {
                            "items": store.list_daily_package_runs(
                                status=query["status"],
                                limit=query["limit"],
                            )
                        }
                    )
                elif path == "/manage/daily-package-runs/content":
                    from tele_mess_core.daily import read_run_content

                    body, content_type = read_run_content(
                        store,
                        "package",
                        query["run_id"],
                        query["format"],
                    )
                    self._text(body, content_type=content_type)
                elif path == "/manage/daily-summary-runs":
                    self._json(
                        {
                            "items": store.list_daily_summary_runs(
                                package_run_id=query["package_run_id"],
                                status=query["status"],
                                limit=query["limit"],
                            )
                        }
                    )
                elif path == "/manage/daily-summary-jobs":
                    self._json(
                        {
                            "items": store.list_daily_summary_jobs(
                                job_id=query["job_id"],
                                status=query["status"],
                                limit=query["limit"],
                            )
                        }
                    )
                elif path == "/manage/daily-summary-runs/content":
                    from tele_mess_core.daily import read_run_content

                    body, content_type = read_run_content(
                        store,
                        "summary",
                        query["run_id"],
                        "md",
                    )
                    self._text(body, content_type=content_type)
                elif path == "/manage/daily-summary-records":
                    self._json(
                        {
                            "items": store.list_daily_summary_records(
                                summary_id=query["summary_id"],
                                run_id=query["run_id"],
                                package_run_id=query["package_run_id"],
                                date=query["date"],
                                date_from=query["date_from"],
                                date_to=query["date_to"],
                                provider=query["provider"],
                                record_type=query["record_type"],
                                important=query["important"],
                                tags=_tags_param(params),
                                q=query["q"],
                                include_deleted=query["include_deleted"],
                                deleted=query["deleted"],
                                include_content=query["include_content"],
                                limit=query["limit"],
                            )
                        }
                    )
                elif path == "/manage/daily-summary-records/item":
                    item = store.get_daily_summary_record(
                        summary_id=query["summary_id"],
                        run_id=query["run_id"],
                        record_type=query["record_type"],
                        include_deleted=query["include_deleted"],
                    )
                    if item is None:
                        raise ValueError("Unknown daily summary record")
                    self._json({"item": item})
                elif path == "/manage/daily-message-points":
                    self._json(
                        {
                            "items": store.list_daily_message_points(
                                point_id=query["point_id"],
                                run_id=query["run_id"],
                                package_run_id=query["package_run_id"],
                                date=query["date"],
                                date_from=query["date_from"],
                                date_to=query["date_to"],
                                source=query["source"],
                                account_id=query["account_id"],
                                origin_id=query["origin_id"],
                                topic_id=query["topic_id"],
                                message_id=query["message_id"],
                                tags=_tags_param(params),
                                importance_min=query["importance_min"],
                                importance_max=query["importance_max"],
                                origin_important=query["origin_important"],
                                q=query["q"],
                                include_incomplete=query["include_incomplete"],
                                limit=query["limit"],
                            )
                        }
                    )
                elif path == "/manage/daily-message-points/item":
                    item = store.get_daily_message_point(query["point_id"])
                    if item is None:
                        raise ValueError("Unknown daily message point")
                    self._json({"item": item})
                else:
                    self._json({"error": "not_found"}, status=HTTPStatus.NOT_FOUND)

            def _handle_write(self, method: str, path: str, endpoint: Any) -> None:
                payload = self._read_json()
                validate_request_payload(endpoint, payload)
                if path == "/manage/accounts" and method == "POST":
                    item = _create_management_account(config, store, payload, telegram_runtime)
                    self._json({"item": item}, status=HTTPStatus.CREATED)
                elif path == "/manage/accounts" and method == "DELETE":
                    item = _delete_management_account(store, payload, telegram_runtime)
                    self._json({"item": item})
                elif path == "/manage/accounts/auth" and method in {"POST", "PATCH"}:
                    item = _update_account_auth(
                        config,
                        store,
                        payload,
                        partial=method == "PATCH",
                        telegram_runtime=telegram_runtime,
                    )
                    self._json({"item": item})
                elif path == "/manage/accounts/auth/status" and method == "POST":
                    item = _auth_status(payload, telegram_runtime)
                    self._json({"item": item})
                elif path == "/manage/accounts/auth/request-code" and method == "POST":
                    item = _request_auth_code(payload, telegram_runtime)
                    self._json({"item": item})
                elif path == "/manage/accounts/auth/submit-code" and method == "POST":
                    item = _submit_auth_code(payload, telegram_runtime)
                    self._json({"item": item})
                elif path == "/manage/origins" and method == "POST":
                    item = _create_origin(store, payload)
                    self._json({"item": item}, status=HTTPStatus.CREATED)
                elif path == "/manage/origins/archive" and method == "PATCH":
                    item = _archive_origin(store, payload)
                    self._json({"item": item})
                elif path == "/manage/origins/important" and method == "PATCH":
                    item = _set_origin_important(store, payload)
                    self._json({"item": item})
                elif path == "/manage/backup-policies" and method in {"POST", "PATCH"}:
                    item = _set_backup_policy(
                        store,
                        payload,
                        telegram_runtime,
                        partial=method == "PATCH",
                    )
                    self._json({"item": item})
                elif path == "/manage/backup-policies" and method == "DELETE":
                    item = _delete_backup_policy(store, payload)
                    self._json({"item": item})
                elif path == "/manage/participants" and method == "POST":
                    item = _create_participant(store, payload)
                    self._json({"item": item}, status=HTTPStatus.CREATED)
                elif path == "/manage/participants" and method == "DELETE":
                    item = _delete_participant(store, payload)
                    self._json({"item": item})
                elif path == "/manage/origins" and method == "DELETE":
                    item = _delete_origin(store, payload)
                    self._json({"item": item})
                elif path == "/manage/discover-origins" and method == "POST":
                    item = _discover_origins(payload, telegram_runtime)
                    self._json({"item": item})
                elif path == "/manage/participants/refresh" and method == "POST":
                    item = _refresh_participants(payload, telegram_runtime)
                    self._json({"item": item})
                elif path == "/manage/operation-events" and method == "DELETE":
                    item = _delete_operation_events(store, payload)
                    self._json({"item": item})
                elif path == "/manage/daily-package-schedule" and method == "PATCH":
                    item = _update_daily_package_schedule(config, store, payload)
                    self._json({"item": item})
                elif path == "/manage/daily-summary-delivery" and method == "PATCH":
                    item = _update_daily_summary_delivery(config, store, payload)
                    self._json({"item": item})
                elif path == "/manage/daily-packages" and method == "POST":
                    item = _create_daily_package(config, store, payload)
                    self._json({"item": item}, status=HTTPStatus.CREATED)
                elif path == "/manage/daily-summaries" and method == "POST":
                    item = _create_daily_summary(config, store, payload, daily_worker)
                    self._json({"item": item}, status=HTTPStatus.CREATED)
                elif path == "/manage/daily-summary-jobs" and method == "POST":
                    item = _create_daily_summary_job(config, store, payload, daily_worker)
                    self._json({"item": item}, status=HTTPStatus.CREATED)
                elif path == "/manage/daily-summary-jobs/cancel" and method == "PATCH":
                    item = _cancel_daily_summary_job(store, payload, daily_worker)
                    self._json({"item": item})
                elif path == "/manage/daily-summary-records" and method == "PATCH":
                    item = _set_daily_summary_records_deleted(store, payload)
                    self._json({"item": item})
                elif path == "/manage/daily-summary-records" and method == "DELETE":
                    item = _set_daily_summary_records_deleted(store, {**payload, "deleted": True})
                    self._json({"item": item})
                else:
                    self._json({"error": "not_found"}, status=HTTPStatus.NOT_FOUND)

            def _handle_mcp(self) -> None:
                status, payload = handle_mcp_request(store, self._read_body())
                if payload is None:
                    self.send_response(int(status))
                    self._security_headers()
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                else:
                    self._json(payload, status=status)

            def _authorized(self, expected: str) -> bool:
                auth = self.headers.get("Authorization", "")
                if hmac.compare_digest(auth, f"Bearer {expected}"):
                    return True
                supplied = self.headers.get("X-Api-Token", "")
                return hmac.compare_digest(supplied, expected)

            def _read_body(self) -> bytes:
                raw_length = self.headers.get("Content-Length", "0") or "0"
                try:
                    length = int(raw_length)
                except ValueError as exc:
                    raise ApiError(HTTPStatus.BAD_REQUEST, "invalid_content_length", "Content-Length must be an integer") from exc
                if length < 0:
                    raise ApiError(HTTPStatus.BAD_REQUEST, "invalid_content_length", "Content-Length must not be negative")
                if length <= 0:
                    return b""
                if length > MAX_JSON_BODY_BYTES:
                    raise ApiError(
                        HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                        "payload_too_large",
                        f"JSON body exceeds {MAX_JSON_BODY_BYTES} bytes",
                    )
                content_type = self.headers.get_content_type()
                if content_type != "application/json":
                    raise ApiError(
                        HTTPStatus.UNSUPPORTED_MEDIA_TYPE,
                        "unsupported_media_type",
                        "Content-Type must be application/json",
                    )
                return self.rfile.read(length)

            def _read_json(self) -> dict[str, Any]:
                body = self._read_body()
                if not body:
                    return {}
                data = json.loads(body.decode("utf-8"))
                if not isinstance(data, dict):
                    raise ValueError("JSON body must be an object")
                return data

            def _json(self, data: Any, status: HTTPStatus = HTTPStatus.OK) -> None:
                body = json.dumps(data, ensure_ascii=False, default=str).encode("utf-8")
                self.send_response(int(status))
                self._security_headers()
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _html(self, html: str, status: HTTPStatus = HTTPStatus.OK) -> None:
                body = html.encode("utf-8")
                self.send_response(int(status))
                self._security_headers()
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _text(self, text: str, content_type: str, status: HTTPStatus = HTTPStatus.OK) -> None:
                body = text.encode("utf-8")
                self.send_response(int(status))
                self._security_headers()
                self.send_header("Content-Type", content_type)
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _media_file(self, item: dict[str, Any] | None) -> None:
                if item is None:
                    self._json({"error": "not_found"}, status=HTTPStatus.NOT_FOUND)
                    return
                path = Path(str(item["file_path"])).expanduser()
                if not path.is_file():
                    self._json({"error": "not_found", "detail": "media file is missing"}, status=HTTPStatus.NOT_FOUND)
                    return
                content_type = _media_content_type(item)
                disposition = _content_disposition(path.name)
                self.send_response(int(HTTPStatus.OK))
                self._security_headers()
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(path.stat().st_size))
                self.send_header("Content-Disposition", disposition)
                self.send_header("Cache-Control", "private, max-age=3600")
                self.end_headers()
                with path.open("rb") as f:
                    while True:
                        chunk = f.read(1024 * 256)
                        if not chunk:
                            break
                        self.wfile.write(chunk)

            def _security_headers(self) -> None:
                self.send_header("X-Content-Type-Options", "nosniff")
                self.send_header("Referrer-Policy", "no-referrer")
                self.send_header("X-Frame-Options", "DENY")
                self.send_header(
                    "Content-Security-Policy",
                    "default-src 'self'; base-uri 'none'; connect-src 'self'; "
                    "form-action 'self'; frame-ancestors 'none'; img-src 'self' data:; "
                    "script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'",
                )

        return Handler


def _validate_server_auth(host: str, token: str, allow_unauthenticated_localhost: bool) -> None:
    if token:
        return
    if not allow_unauthenticated_localhost:
        raise ValueError(
            "server.token is required; set server.allow_unauthenticated_localhost=true only for isolated local development"
        )
    if not _is_loopback_host(host):
        raise ValueError("Unauthenticated server mode is only allowed on a loopback host")


def _is_loopback_host(host: str) -> bool:
    normalized = str(host or "").strip().lower()
    if normalized == "localhost":
        return True
    try:
        return ipaddress.ip_address(normalized).is_loopback
    except ValueError:
        return False


def _capabilities() -> dict[str, Any]:
    return {
        "mode": "single-user-multi-telegram-account",
        "sync": [
            "state",
            "events",
            "messages",
            "accounts",
            "chats",
            "search",
            "media_files",
            "media_file_content",
            "message_media_files",
        ],
        "management": [
            "account_status",
            "account_auth_state",
            "origin_registry",
            "backup_policy",
            "participant_registry",
            "capture_cursors",
            "live_origin_discovery",
            "live_participant_refresh",
            "live_account_auth",
            "operation_events",
            "operation_event_delete",
            "detailed_operation_events",
            "daily_package_schedule",
            "daily_package_runs",
            "daily_summary_runs",
            "daily_summary_records",
            "daily_message_points",
            "daily_summary_delivery",
            "web_console",
        ],
        "auth_flow": {
            "status": "implemented",
            "note": "Remote clients can request a Telegram login code, submit it, and provide a 2FA password when Telegram requires one.",
        },
        "api_contract": {
            "version": API_CONTRACT_VERSION,
            "hash": API_CONTRACT_HASH,
            "manifest_url": API_MANIFEST_PATH,
            "openapi_url": OPENAPI_PATH,
            "markdown_url": MARKDOWN_API_DOC_PATH,
        },
        "mcp": {
            "endpoint": MCP_PATH,
            "transport": "streamable-http",
            "protocol_versions": list(MCP_PROTOCOL_VERSIONS),
            "tools": [tool.name for tool in MCP_TOOLS],
        },
    }


def _delete_operation_events(store: ArchiveStore, payload: dict[str, Any]) -> dict[str, Any]:
    raw_ids = payload.get("ids")
    if raw_ids is None:
        raw_ids = [payload.get("id")]
    if not isinstance(raw_ids, list):
        raise ValueError("ids must be a list")
    ids = [int(item) for item in raw_ids if item is not None and item != ""]
    if not ids:
        raise ValueError("Missing required field: id")
    deleted = store.delete_operation_events(ids)
    return {"ids": ids, "deleted": deleted}


def _summary_record_ids(payload: dict[str, Any]) -> list[str]:
    raw_ids = payload.get("summary_ids")
    if raw_ids is None:
        raw_ids = payload.get("ids")
    if raw_ids is None:
        raw_ids = [payload.get("summary_id")]
    if not isinstance(raw_ids, list):
        raise ValueError("summary_ids must be a list")
    ids: list[str] = []
    seen: set[str] = set()
    for item in raw_ids:
        summary_id = str(item or "").strip()
        if not summary_id or summary_id in seen:
            continue
        seen.add(summary_id)
        ids.append(summary_id)
    if not ids:
        raise ValueError("Missing required field: summary_id")
    return ids


def _set_daily_summary_records_deleted(store: ArchiveStore, payload: dict[str, Any]) -> dict[str, Any]:
    summary_ids = _summary_record_ids(payload)
    deleted = _payload_bool(payload, "deleted", True)
    changed_rows = store.set_daily_summary_records_deleted(summary_ids, deleted=deleted)
    return {"summary_ids": summary_ids, "deleted": deleted, "changed_rows": changed_rows}


def _account_config(config: "AppConfig | None", store: ArchiveStore, account_id: str) -> "TelegramAccountConfig":
    if config is None:
        raise ValueError("Server config is required for live Telegram management actions")
    from tele_mess_core.config import resolve_account_config

    return resolve_account_config(config, store, account_id)


def _normalized_session_dir(config: "AppConfig | None", raw: str | None) -> str | None:
    if not raw:
        return None
    from tele_mess_core.config import resolve_workspace_path

    path = Path(raw).expanduser()
    if path.is_absolute():
        return str(path.resolve())
    if config is None:
        raise ValueError("session_dir must be absolute when server config is unavailable")
    return str(resolve_workspace_path(config, path))


def _find_account(store: ArchiveStore, source: str, account_id: str) -> dict[str, Any]:
    item = store.get_management_account(source, account_id)
    if item is None:
        raise ValueError("account was not persisted")
    return item


def _find_origin(store: ArchiveStore, source: str, account_id: str, origin_id: int, topic_id: int) -> dict[str, Any]:
    item = store.get_origin(source, account_id, origin_id, topic_id)
    if item is None:
        raise ValueError("origin was not persisted")
    return item


def _find_policy(store: ArchiveStore, source: str, account_id: str, origin_id: int, topic_id: int) -> dict[str, Any]:
    item = store.get_backup_policy(source, account_id, origin_id, topic_id)
    if item is None:
        raise ValueError("backup policy was not persisted")
    return item


def _find_participant(store: ArchiveStore, source: str, account_id: str, origin_id: int, user_id: int) -> dict[str, Any]:
    item = store.get_participant(source, account_id, origin_id, user_id)
    if item is None:
        raise ValueError("participant was not persisted")
    return item


def _source(payload: dict[str, Any]) -> str:
    return str(payload.get("source") or SOURCE_TELEGRAM)


def _public_raw_json(payload: dict[str, Any], hidden: set[str] | None = None) -> str:
    hidden = hidden or set()
    public = {key: value for key, value in payload.items() if key not in hidden}
    return json.dumps(public, ensure_ascii=False, default=str)


def _required_str(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    if value is None or value == "":
        raise ValueError(f"Missing required field: {key}")
    return str(value)


def _required_int(payload: dict[str, Any], key: str) -> int:
    value = payload.get(key)
    if value is None or value == "":
        raise ValueError(f"Missing required field: {key}")
    return int(value)


def _optional_payload_str(payload: dict[str, Any], key: str) -> str | None:
    value = payload.get(key)
    if value is None or value == "":
        return None
    return str(value)


def _optional_payload_int(payload: dict[str, Any], key: str) -> int | None:
    value = payload.get(key)
    if value is None or value == "":
        return None
    return int(value)


def _payload_int(payload: dict[str, Any], key: str, default: int) -> int:
    value = payload.get(key, default)
    if value is None or value == "":
        return default
    return int(value)


def _payload_bool(payload: dict[str, Any], key: str, default: bool) -> bool:
    value = payload.get(key, default)
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return bool(value)


def _tags_param(params: dict[str, list[str]]) -> list[str]:
    values: list[str] = []
    for item in params.get("tag", []):
        values.append(item)
    for item in params.get("tags", []):
        values.extend(part for part in item.split(",") if part.strip())
    tags: list[str] = []
    seen: set[str] = set()
    for value in values:
        tag = value.strip()
        key = tag.lower()
        if tag and key not in seen:
            seen.add(key)
            tags.append(tag)
    return tags


from tele_mess_core.server.api_management import (  # noqa: E402
    _account_mutation_lock,
    _archive_origin,
    _auth_status,
    _cancel_daily_summary_job,
    _create_daily_package,
    _create_daily_summary,
    _create_daily_summary_job,
    _create_management_account,
    _create_origin,
    _create_participant,
    _daily_package_schedule_item,
    _daily_scope,
    _daily_summary_delivery,
    _delete_backup_policy,
    _delete_management_account,
    _delete_origin,
    _delete_participant,
    _discover_origins,
    _refresh_participants,
    _request_auth_code,
    _require_telegram_runtime,
    _set_backup_policy,
    _set_origin_important,
    _submit_auth_code,
    _telegram_account_id,
    _update_account_auth,
    _update_daily_package_schedule,
    _update_daily_summary_delivery,
)
