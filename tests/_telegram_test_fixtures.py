from __future__ import annotations

import asyncio
import errno
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from tele_mess_core.archive import ArchiveStore
from tele_mess_core.config import BackfillConfig, MediaDownloadConfig, TelegramAccountConfig
from tele_mess_core.models import BackupPolicyRecord, CaptureCursorRecord, SOURCE_TELEGRAM
from tele_mess_core.telegram.ingest import CaptureTarget, TelegramArchiveService


class FakeEntity:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)

    def to_dict(self):
        return dict(self.__dict__)


class FakeMessage:
    def __init__(
        self,
        message_id: int,
        chat_id: int,
        text: str = "hello",
        media: object | None = None,
        reply_to: object | None = None,
        fail_download_times: int = 0,
        empty_download: bool = False,
    ):
        self.id = message_id
        self.chat_id = chat_id
        self.sender_id = 7
        self.date = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.edit_date = None
        self.text = text
        self.media = media
        self.grouped_id = 99 if media else None
        self.reply_to_msg_id = None
        self.reply_to = reply_to
        self.fwd_from = None
        self.reactions = None
        self.fail_download_times = fail_download_times
        self.empty_download = empty_download
        self.download_attempts = 0

    async def get_sender(self):
        return FakeEntity(id=7, username="alice", first_name="Alice", last_name="", bot=False)

    async def get_chat(self):
        return FakeEntity(id=self.chat_id, title="Source Group", username=None)

    async def download_media(self, file):
        self.download_attempts += 1
        if self.fail_download_times > 0:
            self.fail_download_times -= 1
            raise RuntimeError("temporary network error")
        if self.empty_download:
            return None
        target = Path(file) / f"{self.id}.bin"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"media")
        return str(target)

    def to_dict(self):
        return {"id": self.id, "chat_id": self.chat_id, "text": self.text, "has_media": self.media is not None}


class MessageMediaWebPage:
    def __init__(self, webpage):
        self.webpage = webpage


class MessageMediaDocument:
    def __init__(self, document=None):
        self.document = document


class Document:
    def __init__(self, attributes=None):
        self.attributes = list(attributes or [])


class DocumentAttributeSticker:
    def __init__(self, alt: str = ""):
        self.alt = alt


class DocumentAttributeCustomEmoji:
    def __init__(self, alt: str = ""):
        self.alt = alt


class WebPage:
    def __init__(self, document=None, photo=None):
        self.document = document
        self.photo = photo


class WebPagePending:
    pass


class FloodWaitError(RuntimeError):
    def __init__(self, seconds: int):
        super().__init__(f"A wait of {seconds} seconds is required")
        self.seconds = seconds


class ChannelPrivateError(RuntimeError):
    pass


class FakeBackfillIterator:
    def __init__(
        self,
        messages: list[FakeMessage] | None = None,
        error: Exception | None = None,
        on_exhausted=None,
    ):
        self.messages = list(messages or [])
        self.error = error
        self.on_exhausted = on_exhausted
        self.exhausted = False

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self.error:
            error = self.error
            self.error = None
            raise error
        if not self.messages:
            if not self.exhausted:
                self.exhausted = True
                if self.on_exhausted is not None:
                    self.on_exhausted()
            raise StopAsyncIteration
        return self.messages.pop(0)


class FakeBackfillClient:
    def __init__(self, results):
        self.results = results
        self.calls = []

    def iter_messages(self, chat_id, **kwargs):
        self.calls.append((chat_id, kwargs))
        result = self.results[chat_id]
        if isinstance(result, Exception):
            return FakeBackfillIterator(error=result)
        return FakeBackfillIterator(messages=result)


class FakePagedBackfillClient:
    """Small Telethon history model that enforces cursor, head, and page bounds."""

    def __init__(self, histories: dict[int, list[FakeMessage]]):
        self.histories = {chat_id: list(messages) for chat_id, messages in histories.items()}
        self.calls: list[tuple[int, dict[str, object]]] = []
        self.head_calls: list[tuple[int, dict[str, object]]] = []
        self.fail_next_get_messages: dict[int, int] = {}
        self.fail_next_reverse_pages: dict[int, int] = {}
        self.fail_on_reverse_call: dict[int, int] = {}
        self.reverse_call_counts: dict[int, int] = {}
        self.append_after_next_reverse_page: dict[int, FakeMessage] = {}

    async def get_messages(self, chat_id, **kwargs):
        self.head_calls.append((chat_id, kwargs))
        if self.fail_next_get_messages.get(chat_id, 0) > 0:
            self.fail_next_get_messages[chat_id] -= 1
            raise RuntimeError("temporary head failure")
        messages = self._filtered_messages(chat_id, kwargs, reverse=False)
        limit = kwargs.get("limit", 1)
        return messages if limit is None else messages[: int(limit)]

    def iter_messages(self, chat_id, **kwargs):
        self.calls.append((chat_id, dict(kwargs)))
        reverse = bool(kwargs.get("reverse", False))
        if reverse:
            reverse_call = self.reverse_call_counts.get(chat_id, 0) + 1
            self.reverse_call_counts[chat_id] = reverse_call
            if self.fail_on_reverse_call.get(chat_id) == reverse_call:
                self.fail_on_reverse_call.pop(chat_id, None)
                return FakeBackfillIterator(error=RuntimeError("temporary paged history failure"))
        if reverse and self.fail_next_reverse_pages.get(chat_id, 0) > 0:
            self.fail_next_reverse_pages[chat_id] -= 1
            return FakeBackfillIterator(error=RuntimeError("temporary history failure"))

        messages = self._filtered_messages(chat_id, kwargs, reverse=reverse)
        limit = kwargs.get("limit")
        if limit is not None:
            messages = messages[: int(limit)]

        append_message = self.append_after_next_reverse_page.pop(chat_id, None) if reverse else None

        def append_new_head() -> None:
            if append_message is not None:
                self.histories[chat_id].append(append_message)

        return FakeBackfillIterator(
            messages=messages,
            on_exhausted=append_new_head if append_message is not None else None,
        )

    def _filtered_messages(self, chat_id: int, kwargs: dict[str, object], *, reverse: bool) -> list[FakeMessage]:
        messages = list(self.histories[chat_id])
        reply_to = int(kwargs.get("reply_to") or 0)
        if reply_to:
            messages = [message for message in messages if _fake_topic_id(message) == reply_to]

        min_id = int(kwargs.get("min_id") or 0)
        max_id = int(kwargs.get("max_id") or 0)
        offset_id = int(kwargs.get("offset_id") or 0)
        messages = [message for message in messages if int(message.id) > min_id]
        if max_id:
            messages = [message for message in messages if int(message.id) < max_id]
        if offset_id:
            if reverse:
                messages = [message for message in messages if int(message.id) > offset_id]
            else:
                messages = [message for message in messages if int(message.id) < offset_id]
        return sorted(messages, key=lambda message: int(message.id), reverse=not reverse)


class BlockingPagedBackfillClient(FakePagedBackfillClient):
    def __init__(self, histories: dict[int, list[FakeMessage]]):
        super().__init__(histories)
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.active_gets = 0
        self.max_active_gets = 0

    async def get_messages(self, chat_id, **kwargs):
        self.active_gets += 1
        self.max_active_gets = max(self.max_active_gets, self.active_gets)
        try:
            if not self.entered.is_set():
                self.entered.set()
                await self.release.wait()
            return await super().get_messages(chat_id, **kwargs)
        finally:
            self.active_gets -= 1


class FakeMediaClient:
    """Minimal client fake supporting message refresh for the decoupled media download worker."""

    def __init__(self, *messages: FakeMessage) -> None:
        self.messages: dict[tuple[int, int], FakeMessage] = {
            (int(msg.chat_id), int(msg.id)): msg for msg in messages
        }
        self.refresh_calls: list[tuple[int, int]] = []

    def add(self, message: FakeMessage) -> None:
        self.messages[(int(message.chat_id), int(message.id))] = message

    async def get_messages(self, chat_id: int, ids: int | None = None, **kwargs):
        if ids is not None:
            self.refresh_calls.append((int(chat_id), int(ids)))
            return self.messages.get((int(chat_id), int(ids)))
        return [msg for (cid, _mid), msg in self.messages.items() if cid == int(chat_id)]


def _fake_topic_id(message: FakeMessage) -> int:
    reply_to = getattr(message, "reply_to", None)
    return int(getattr(reply_to, "reply_to_top_id", 0) or 0)



class _TelegramIngestTestBase(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ArchiveStore(Path(self.tmp.name) / "archive.db")
        self.store.initialize()
        self.config = TelegramAccountConfig(
            account_id="main",
            api_id=1,
            api_hash="hash",
            session_name="main",
        )
        self.service = TelegramArchiveService(self.config, self.store, media_download=MediaDownloadConfig(retries=2, retry_delay_seconds=0))

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()
