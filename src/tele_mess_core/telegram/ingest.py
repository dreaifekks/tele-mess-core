from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone as dt_timezone
import json
import logging
import os
import shutil
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from tele_mess_core.archive import ArchiveStore
from tele_mess_core.config import BackfillConfig, MediaDownloadConfig, TelegramAccountConfig
from tele_mess_core.models import (
    AccountAuthRecord,
    AccountRecord,
    CaptureCursorRecord,
    ChatRecord,
    MediaFileRecord,
    MessageRecord,
    OperationEventRecord,
    SOURCE_TELEGRAM,
    UserRecord,
    to_iso,
    utc_now_iso,
)
from tele_mess_core.telegram.ingest_backfill import (
    _TelegramIngestBackfillMixin,
    _coerce_messages,
    _seconds_until_iso,
)
from tele_mess_core.telegram.ingest_media import (
    _MediaDownloadResultError,
    _MediaTooLargeAbort,
    _TelegramIngestMediaMixin,
    _accepts_progress_callback,
    _await_shielded_task,
    _exclusive_media_target_path,
    _message_media_downloadable,
    _message_media_size_bytes,
    _parse_staging_dir_name,
    _photo_max_size_bytes,
    _positive_int,
    _run_cleanup_in_thread,
)
from tele_mess_core.telegram.runtime import classify_telegram_exception


@dataclass(frozen=True, slots=True)
class CaptureTarget:
    chat_id: int
    topic_id: int = 0


@dataclass(eq=False, slots=True)
class _InflightFetchState:
    deleted: bool = False


class TelegramArchiveService(_TelegramIngestMediaMixin, _TelegramIngestBackfillMixin):
    def __init__(
        self,
        config: TelegramAccountConfig,
        store: ArchiveStore,
        backfill: BackfillConfig | None = None,
        media_download: MediaDownloadConfig | None = None,
        *,
        auth_owner_provider: Callable[[], tuple[str, int]] | None = None,
        account_generation: int | None = None,
        on_stale: Callable[[], None] | None = None,
    ):
        self.config = config
        self.backfill = backfill or BackfillConfig()
        self.media_download = media_download or MediaDownloadConfig()
        self.account_id = config.account_id
        self.store = store
        self._auth_owner_provider = auth_owner_provider
        self._account_generation = account_generation
        self._on_stale = on_stale
        self.logger = logging.getLogger(__name__)
        self.client = None
        self._handlers_registered = False
        self._backfill_lock = asyncio.Lock()
        self._retry_targets: set[CaptureTarget] = set()
        self._retry_task: asyncio.Task[None] | None = None
        self._media_wakeup = asyncio.Event()
        self._media_worker_task: asyncio.Task[None] | None = None
        self._media_cleanup_stop = threading.Event()
        self._media_cleanup_inflight: tuple[threading.Event, asyncio.Event] | None = None
        self._media_cleanup_failures: dict[str, int] = {}
        self._backfill_retry_wait_seconds = 5.0
        self._closed = False
        self._disabled = False
        self._inflight_fetches: dict[tuple[int, int], dict[int, _InflightFetchState]] = {}

    async def run(self) -> None:
        from telethon import TelegramClient

        self.config.session_dir.mkdir(parents=True, exist_ok=True)
        session_file = self.config.session_dir / self.config.session_name
        client = TelegramClient(
            str(session_file),
            self.config.api_id,
            self.config.api_hash,
            catch_up=True,
            sequential_updates=True,
        )
        self.client = client
        self.register_handlers(client)
        try:
            await client.start()
            await self.activate(client)
            await client.run_until_disconnected()
        finally:
            await self.stop()
            if client.is_connected():
                await client.disconnect()

    async def attach(self, client: Any) -> bool:
        self.register_handlers(client)
        return await self.activate(client)

    def register_handlers(self, client: Any) -> None:
        from telethon import TelegramClient, events, utils
        from telethon.tl.types import MessageService, UpdateMessageReactions

        if not isinstance(client, TelegramClient):
            # Tests and compatible adapters may provide a duck-typed client.
            self.logger.debug("Attaching non-TelegramClient adapter for account %s", self.account_id)
        self.client = client
        if self._handlers_registered:
            return

        @client.on(events.NewMessage())
        async def on_new(event: Any) -> None:
            if self._closed or self._disabled or isinstance(event.message, MessageService):
                return
            await self._store_message(event.message, event_type="new")

        @client.on(events.MessageEdited())
        async def on_edit(event: Any) -> None:
            if self._closed or self._disabled:
                return
            original_update = getattr(event, "original_update", None)
            if isinstance(original_update, UpdateMessageReactions):
                return
            if not getattr(event.message, "edit_date", None):
                return
            await self._store_message(event.message, event_type="edit")

        @client.on(events.MessageDeleted())
        async def on_delete(event: Any) -> None:
            if self._closed or self._disabled:
                return
            deleted_ids = [int(mid) for mid in getattr(event, "deleted_ids", None) or []]
            if not deleted_ids:
                return
            chat_id = getattr(event, "chat_id", None)
            at = utc_now_iso()
            raw = {"deleted_ids": list(deleted_ids)}
            if chat_id is None:
                inflight_by_msg: dict[int, set[int]] = {}
                for (cid, mid), states in self._inflight_fetches.items():
                    if states and cid > -1000000000000 and mid in deleted_ids:
                        inflight_by_msg.setdefault(mid, set()).add(cid)
                _seqs, resolved_chat_ids = self.store.resolve_and_mark_deleted_without_chat(
                    source=SOURCE_TELEGRAM,
                    account_id=self.account_id,
                    message_ids=deleted_ids,
                    inflight_chat_ids_by_message=inflight_by_msg,
                    event_at=at,
                    raw_payload=raw,
                    expected_generation=self._account_generation,
                )
                for deleted_id, resolved_chat_id in resolved_chat_ids.items():
                    for state in self._inflight_fetches.get((resolved_chat_id, deleted_id), {}).values():
                        state.deleted = True
                return
            target_chat_id = int(chat_id)
            for deleted_id in deleted_ids:
                for state in self._inflight_fetches.get((target_chat_id, deleted_id), {}).values():
                    state.deleted = True
            self.store.mark_deleted(
                source=SOURCE_TELEGRAM,
                account_id=self.account_id,
                chat_id=target_chat_id,
                message_ids=deleted_ids,
                event_at=at,
                raw_payload=raw,
                expected_generation=self._account_generation,
            )

        @client.on(events.Raw)
        async def on_raw(event: Any) -> None:
            if self._closed or self._disabled or not isinstance(event, UpdateMessageReactions):
                return
            chat_id = int(utils.get_peer_id(event.peer))
            self.store.update_reactions(
                source=SOURCE_TELEGRAM,
                account_id=self.account_id,
                chat_id=chat_id,
                message_id=int(event.msg_id),
                reactions=_reaction_payload(event),
                event_at=utc_now_iso(),
                raw_payload=_safe_dict(event),
                expected_generation=self._account_generation,
            )

        self._handlers_registered = True

    def _account_generation_is_current(self) -> bool:
        if self._account_generation is None:
            return True
        return self.store.account_generation_matches(
            SOURCE_TELEGRAM,
            self.account_id,
            expected_generation=self._account_generation,
        )

    def _mark_stale(self) -> None:
        self._disabled = True
        self._closed = True
        self._media_cleanup_stop.set()
        self._retry_targets.clear()
        self._media_wakeup.set()
        if self._on_stale is not None:
            try:
                self._on_stale()
            except Exception:
                self.logger.debug("on_stale callback failed for account %s", self.account_id, exc_info=True)

    def _stop_if_generation_stale(self) -> bool:
        if not self._account_generation_is_current():
            self._mark_stale()
            return True
        return False

    def _deactivate_if_stale(self) -> bool:
        if self._closed or self._disabled:
            return True
        return self._stop_if_generation_stale()

    async def activate(self, client: Any) -> bool:
        self._closed = False
        self._disabled = False
        self.register_handlers(client)
        if not await client.is_user_authorized():
            raise RuntimeError(f"Telegram account {self.account_id} is not authorized")
        now = utc_now_iso()
        owner_id: str | None = None
        owner_epoch: int | None = None
        if self._auth_owner_provider is not None:
            owner_id, owner_epoch = self._auth_owner_provider()
        wrote = self.store.upsert_account_auth(
            AccountAuthRecord(
                source=SOURCE_TELEGRAM,
                account_id=self.account_id,
                auth_state="authorized",
                session_name=self.config.session_name,
                session_dir=str(self.config.session_dir),
                updated_at=now,
            ),
            owner_id=owner_id,
            owner_epoch=owner_epoch,
            expected_generation=self._account_generation,
            account_record=AccountRecord(
                source=SOURCE_TELEGRAM,
                account_id=self.account_id,
                display_name=self.account_id,
                kind="telegram",
                updated_at=now,
            ),
        )
        if not wrote:
            self._mark_stale()
            return False
        catch_up = getattr(client, "catch_up", None)
        if callable(catch_up):
            await catch_up()
        if self._deactivate_if_stale():
            return False
        self._start_media_worker()
        refreshed = await self.refresh_capture_targets()
        return bool(refreshed and not self._disabled)

    async def refresh_capture_targets(self) -> bool:
        if self._deactivate_if_stale():
            return False
        capture_targets = self._capture_targets()
        self.logger.info(
            "Monitoring Telegram messages for account %s with %s enabled capture targets",
            self.account_id,
            len(capture_targets),
        )
        failed_targets = await self._backfill_capture_targets(capture_targets)
        if self._deactivate_if_stale():
            return False
        self._schedule_backfill_retry(failed_targets)
        self._media_wakeup.set()
        return True

    async def stop(self) -> None:
        self._closed = True
        self._disabled = True
        self._media_cleanup_stop.set()
        self._retry_targets.clear()
        self._media_wakeup.set()
        task = self._retry_task
        if task is not None:
            if not task.done():
                task.cancel()
            await _await_shielded_task(task)
            if self._retry_task is task and task.done():
                self._retry_task = None
        media_task = self._media_worker_task
        if media_task is not None:
            if not media_task.done():
                media_task.cancel()
            await _await_shielded_task(media_task)
            if self._media_worker_task is media_task and media_task.done():
                self._media_worker_task = None
        inflight = self._media_cleanup_inflight
        if inflight is not None:
            thread_done, async_done = inflight
            if not thread_done.is_set():
                await async_done.wait()
            if thread_done.is_set() and self._media_cleanup_inflight is inflight:
                self._media_cleanup_inflight = None

    def _capture_targets(self) -> list[CaptureTarget]:
        targets: list[CaptureTarget] = []
        for policy in self.store.list_backup_policies(account_id=self.account_id):
            if policy.get("source") != SOURCE_TELEGRAM or not policy.get("enabled"):
                continue
            origin_id = int(policy["origin_id"])
            topic_id = int(policy.get("topic_id") or 0)
            effective = self.store.resolve_effective_backup_policy(
                SOURCE_TELEGRAM,
                self.account_id,
                origin_id,
                topic_id,
            )
            if not effective.get("enabled"):
                continue
            targets.append(CaptureTarget(origin_id, topic_id))
        return _dedupe_capture_targets(targets)

    def _register_inflight_fetch(self, chat_id: int, message_id: int) -> _InflightFetchState:
        state = _InflightFetchState()
        self._inflight_fetches.setdefault((chat_id, message_id), {})[id(state)] = state
        return state

    def _unregister_inflight_fetch(
        self,
        chat_id: int,
        message_id: int,
        state: _InflightFetchState,
    ) -> None:
        fetch_key = (chat_id, message_id)
        bucket = self._inflight_fetches.get(fetch_key)
        if bucket is not None:
            bucket.pop(id(state), None)
            if not bucket:
                self._inflight_fetches.pop(fetch_key, None)

    def _unregister_backfill_entries(
        self,
        entries: list[tuple[Any, _InflightFetchState | None]],
    ) -> None:
        for message, state in entries:
            if state is not None:
                self._unregister_inflight_fetch(int(message.chat_id), int(message.id), state)

    def _should_download_media_for(
        self,
        chat_id: int,
        topic_id: int,
        *,
        is_sticker_like: bool,
    ) -> bool:
        policy = self._policy_for(chat_id, topic_id)
        if not policy.get("enabled", False):
            return False
        if is_sticker_like:
            return bool(policy.get("download_stickers", False))
        return bool(policy.get("download_media", False))

    async def _store_message(
        self,
        message: Any,
        event_type: str,
        *,
        fetch_state: _InflightFetchState | None = None,
    ) -> bool:
        if self._closed or self._disabled:
            return False
        chat_id = int(message.chat_id)
        message_id = int(message.id)
        topic_id = _topic_id(message)
        owned_state = fetch_state is None
        active_state = self._register_inflight_fetch(chat_id, message_id) if owned_state else fetch_state
        assert active_state is not None
        built_record: MessageRecord | None = None
        is_sticker_like = _message_media_is_sticker_like(message)
        try:
            if active_state.deleted:
                return False
            policy = self._policy_for(chat_id, topic_id)
            if not policy.get("enabled", False):
                return False

            sent_at = to_iso(getattr(message, "date", None)) or utc_now_iso()
            sender = None
            chat = None
            try:
                sender = await message.get_sender()
            except Exception as exc:
                self.logger.debug("Failed to fetch sender for %s: %s", getattr(message, "id", "?"), exc)
            try:
                chat = await message.get_chat()
            except Exception as exc:
                self.logger.debug("Failed to fetch chat for %s: %s", getattr(message, "id", "?"), exc)

            if active_state.deleted:
                return False

            def _build_record(effective: dict[str, Any]) -> MessageRecord:
                nonlocal built_record
                capture_text = bool(effective.get("capture_text", True))
                capture_media_metadata = bool(effective.get("capture_media_metadata", True))
                download_media = bool(effective.get("download_media", False))
                download_stickers = bool(effective.get("download_stickers", False))
                message_text = getattr(message, "text", None) if capture_text else None
                if is_sticker_like:
                    message_text = _sticker_archive_text(message, include_message_text=capture_text)
                captures_media = (
                    bool(getattr(message, "media", None))
                    and (
                        download_stickers
                        if is_sticker_like
                        else capture_media_metadata or download_media
                    )
                )
                built_record = MessageRecord(
                    source=SOURCE_TELEGRAM,
                    account_id=self.account_id,
                    chat_id=chat_id,
                    message_id=message_id,
                    topic_id=topic_id,
                    sender_id=getattr(sender, "id", None) if sender else getattr(message, "sender_id", None),
                    sender_name=_display_name(sender),
                    sender_username=getattr(sender, "username", None) if sender else None,
                    sent_at=sent_at,
                    edited_at=to_iso(getattr(message, "edit_date", None)),
                    ingested_at=utc_now_iso(),
                    text=message_text,
                    has_media=captures_media,
                    media_kind=type(message.media).__name__ if captures_media else None,
                    grouped_id=str(message.grouped_id)
                    if captures_media and getattr(message, "grouped_id", None)
                    else None,
                    reply_to_message_id=getattr(message, "reply_to_msg_id", None),
                    forward_from_id=_forward_from_id(message),
                    forward_from_name=_forward_from_name(message),
                    permalink=_permalink(chat, message, chat_id=int(message.chat_id)),
                    reactions_json=json.dumps(_message_reactions(message), ensure_ascii=False, default=str)
                    if getattr(message, "reactions", None)
                    else None,
                    raw_json=json.dumps(_safe_dict(message), ensure_ascii=False, default=str)
                    if capture_media_metadata and captures_media
                    else None,
                )
                return built_record

            enqueued_media = False

            def _build_media_job(
                effective: dict[str, Any],
                record: MessageRecord,
            ) -> dict[str, Any] | None:
                nonlocal enqueued_media
                raw_media = getattr(message, "media", None)
                if raw_media is None:
                    return None
                download_media = bool(effective.get("download_media", False))
                download_stickers = bool(effective.get("download_stickers", False))
                should_download = download_stickers if is_sticker_like else download_media
                if not _message_media_downloadable(
                    message,
                    include_stickers=True if is_sticker_like else False,
                ):
                    return {
                        "skip_reason": "media_removed_on_edit",
                        "only_if_replace": True,
                        "supersede_existing_media": True,
                        "media_kind": record.media_kind,
                        "is_sticker_like": is_sticker_like,
                        "max_attempts": self.media_download.effective_max_attempts(),
                        "target_edited_at": record.edited_at,
                    }
                if not should_download:
                    return {
                        "skip_reason": "policy_disabled",
                        "only_if_replace": True,
                        "supersede_existing_media": False,
                        "media_kind": record.media_kind,
                        "is_sticker_like": is_sticker_like,
                        "max_attempts": self.media_download.effective_max_attempts(),
                        "target_edited_at": record.edited_at,
                    }
                max_bytes = self.media_download.max_file_size_bytes()
                known_size = _message_media_size_bytes(message)
                if max_bytes is not None and known_size is not None and known_size > max_bytes:
                    return {
                        "skip_reason": "media_too_large",
                        "media_kind": record.media_kind,
                        "is_sticker_like": is_sticker_like,
                        "max_attempts": self.media_download.effective_max_attempts(),
                        "target_edited_at": record.edited_at,
                    }
                enqueued_media = True
                return {
                    "media_kind": record.media_kind,
                    "is_sticker_like": is_sticker_like,
                    "max_attempts": self.media_download.effective_max_attempts(),
                    "replace_existing": event_type == "edit",
                    "target_edited_at": record.edited_at,
                }

            result = self.store.upsert_message_if_policy_enabled(
                source=SOURCE_TELEGRAM,
                account_id=self.account_id,
                chat_id=chat_id,
                topic_id=topic_id,
                event_type=event_type,
                build_record=_build_record,
                build_media_job=_build_media_job,
                expected_generation=self._account_generation,
                chat_record=_chat_record(self.account_id, chat, chat_id=chat_id) if chat else None,
                user_record=_user_record(self.account_id, sender) if sender else None,
                update_capture_cursor=True,
            )
            if result is None or built_record is None:
                self._deactivate_if_stale()
                return False
        finally:
            self._unregister_inflight_fetch(chat_id, message_id, active_state)

        if enqueued_media:
            self._media_wakeup.set()
        return True

    def _policy_for(self, chat_id: int, topic_id: int | None = None) -> dict[str, Any]:
        return self.store.resolve_effective_backup_policy(
            SOURCE_TELEGRAM,
            self.account_id,
            int(chat_id),
            int(topic_id or 0),
        )

    def _update_capture_cursor(
        self,
        chat_id: int,
        topic_id: int | None,
        message_id: int,
        message_at: str | None,
    ) -> bool:
        wrote = self.store.upsert_capture_cursor(
            CaptureCursorRecord(
                source=SOURCE_TELEGRAM,
                account_id=self.account_id,
                origin_id=chat_id,
                topic_id=topic_id or 0,
                last_message_id=message_id,
                last_message_at=message_at,
                updated_at=utc_now_iso(),
            ),
            expected_generation=self._account_generation,
        )
        if not wrote:
            self._mark_stale()
        return wrote

    def _record_operation(
        self,
        operation: str,
        status: str,
        subject_type: str | None = None,
        subject_id: str | None = None,
        error: dict[str, Any] | None = None,
    ) -> None:
        self.store.add_operation_event(
            OperationEventRecord(
                source=SOURCE_TELEGRAM,
                account_id=self.account_id,
                operation=operation,
                status=status,
                subject_type=subject_type,
                subject_id=subject_id,
                error_code=error.get("code") if error else None,
                message=error.get("message") if error else None,
                retry_after=error.get("retry_after") if error else None,
                occurred_at=utc_now_iso(),
                raw_json=json.dumps(error, ensure_ascii=False, default=str) if error else None,
            ),
            expected_generation=self._account_generation,
        )


def _chat_record(account_id: str, chat: Any, chat_id: int | None = None) -> ChatRecord:
    return ChatRecord(
        source=SOURCE_TELEGRAM,
        account_id=account_id,
        chat_id=int(chat_id if chat_id is not None else getattr(chat, "id")),
        title=getattr(chat, "title", None) or _display_name(chat),
        username=getattr(chat, "username", None),
        kind=type(chat).__name__,
        updated_at=utc_now_iso(),
        raw_json=json.dumps(_safe_dict(chat), ensure_ascii=False, default=str),
    )


def _user_record(account_id: str, user: Any) -> UserRecord:
    return UserRecord(
        source=SOURCE_TELEGRAM,
        account_id=account_id,
        user_id=int(getattr(user, "id")),
        username=getattr(user, "username", None),
        display_name=_display_name(user),
        is_bot=bool(getattr(user, "bot", False)),
        updated_at=utc_now_iso(),
        raw_json=None,
    )


def _display_name(entity: Any) -> str | None:
    if entity is None:
        return None
    first = getattr(entity, "first_name", None) or ""
    last = getattr(entity, "last_name", None) or ""
    name = f"{first} {last}".strip()
    return name or getattr(entity, "title", None) or getattr(entity, "username", None)


def _topic_id(message: Any) -> int | None:
    reply_to = getattr(message, "reply_to", None)
    if not reply_to:
        return None
    top_id = getattr(reply_to, "reply_to_top_id", None)
    if getattr(reply_to, "forum_topic", False):
        return top_id or getattr(reply_to, "reply_to_msg_id", None)
    if top_id:
        return int(top_id)
    return None


def _dedupe_capture_targets(targets: list[CaptureTarget]) -> list[CaptureTarget]:
    unique = {(int(target.chat_id), int(target.topic_id or 0)) for target in targets}
    return [CaptureTarget(chat_id, topic_id) for chat_id, topic_id in sorted(unique)]


def _origin_subject_id(target: CaptureTarget) -> str:
    return f"{target.chat_id}/{target.topic_id}" if target.topic_id else str(target.chat_id)

def _message_media_is_sticker_like(message: Any) -> bool:
    sticker = getattr(message, "sticker", None)
    if sticker:
        return True
    media = getattr(message, "media", None)
    if media is None:
        return False
    if type(media).__name__ == "Document" and _document_has_sticker_attribute(media):
        return True
    document = getattr(media, "document", None)
    if _document_has_sticker_attribute(document):
        return True
    webpage = getattr(media, "webpage", None)
    if type(webpage).__name__ == "WebPage":
        return _document_has_sticker_attribute(getattr(webpage, "document", None))
    return False


def _sticker_archive_text(message: Any, *, include_message_text: bool) -> str:
    original_text = getattr(message, "text", None) if include_message_text else None
    original_text = str(original_text).strip() if original_text else ""
    emoji = _message_sticker_emoji(message)
    if original_text and emoji and original_text != emoji:
        return f"{original_text}\n{emoji}"
    return original_text or emoji or "[sticker]"


def _message_sticker_emoji(message: Any) -> str | None:
    file_info = getattr(message, "file", None)
    file_emoji = getattr(file_info, "emoji", None) if file_info is not None else None
    if file_emoji and str(file_emoji).strip():
        return str(file_emoji).strip()

    media = getattr(message, "media", None)
    documents = [getattr(message, "sticker", None)]
    if type(media).__name__ == "Document":
        documents.append(media)
    documents.append(getattr(media, "document", None))
    webpage = getattr(media, "webpage", None)
    if type(webpage).__name__ == "WebPage":
        documents.append(getattr(webpage, "document", None))

    sticker_attribute_types = {"DocumentAttributeSticker", "DocumentAttributeCustomEmoji"}
    for document in documents:
        for attribute in getattr(document, "attributes", []) or []:
            if type(attribute).__name__ not in sticker_attribute_types:
                continue
            alt = getattr(attribute, "alt", None)
            if alt and str(alt).strip():
                return str(alt).strip()
    return None


def _document_has_sticker_attribute(document: Any) -> bool:
    if document is None:
        return False
    sticker_attribute_types = {"DocumentAttributeSticker", "DocumentAttributeCustomEmoji"}
    return any(type(attribute).__name__ in sticker_attribute_types for attribute in getattr(document, "attributes", []) or [])


def _forward_from_id(message: Any) -> str | None:
    fwd = getattr(message, "fwd_from", None)
    if not fwd:
        return None
    from_id = getattr(fwd, "from_id", None)
    return str(from_id) if from_id else None


def _forward_from_name(message: Any) -> str | None:
    fwd = getattr(message, "fwd_from", None)
    if not fwd:
        return None
    return getattr(fwd, "from_name", None)


def _permalink(chat: Any, message: Any, chat_id: int | None = None) -> str | None:
    if not chat:
        return None
    username = getattr(chat, "username", None)
    if username:
        return f"https://t.me/{username}/{message.id}"
    chat_id_str = str(chat_id if chat_id is not None else getattr(chat, "id", ""))
    if chat_id_str.startswith("-100"):
        return f"https://t.me/c/{chat_id_str[4:]}/{message.id}"
    if chat_id_str.startswith("-"):
        return f"https://t.me/c/{chat_id_str[1:]}/{message.id}"
    return None


def _message_reactions(message: Any) -> Any:
    return _safe_dict(getattr(message, "reactions", None))


def _reaction_payload(event: Any) -> dict[str, Any]:
    reactions = getattr(event, "reactions", None)
    return _safe_dict(reactions) if reactions else {}

def _safe_dict(obj: Any) -> Any:
    if obj is None:
        return None
    if hasattr(obj, "to_dict"):
        return obj.to_dict()
    if hasattr(obj, "to_json"):
        return json.loads(obj.to_json())
    if isinstance(obj, (str, int, float, bool)):
        return obj
    if isinstance(obj, Path):
        return str(obj)
    return str(obj)
