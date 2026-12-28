from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone as dt_timezone
import json
from typing import TYPE_CHECKING, Any

from tele_mess_core.models import CaptureCursorRecord, SOURCE_TELEGRAM, to_iso, utc_now_iso
from tele_mess_core.telegram.runtime import classify_telegram_exception

if TYPE_CHECKING:
    from tele_mess_core.telegram.ingest import CaptureTarget


def _dedupe_capture_targets(*args: Any, **kwargs: Any) -> Any:
    from tele_mess_core.telegram.ingest import _dedupe_capture_targets as _impl
    return _impl(*args, **kwargs)


def _origin_subject_id(*args: Any, **kwargs: Any) -> Any:
    from tele_mess_core.telegram.ingest import _origin_subject_id as _impl
    return _impl(*args, **kwargs)


def _InflightFetchState(*args: Any, **kwargs: Any) -> Any:
    from tele_mess_core.telegram.ingest import _InflightFetchState as _impl
    return _impl(*args, **kwargs)


class _TelegramIngestBackfillMixin:
    def _schedule_backfill_retry(self, targets: list[CaptureTarget]) -> None:
        if self._closed or self._disabled or not targets or not self._account_generation_is_current():
            return
        self._retry_targets.update(targets)
        if self._retry_task is not None and not self._retry_task.done():
            return
        self._retry_task = asyncio.create_task(
            self._retry_failed_backfills(),
            name=f"telegram-backfill-retry-{self.account_id}",
        )

    async def _retry_failed_backfills(self) -> None:
        delay = max(5.0, self._backfill_retry_wait_seconds)
        try:
            while self._retry_targets and not self._closed and not self._disabled:
                await asyncio.sleep(delay)
                if self._deactivate_if_stale():
                    break
                self._backfill_retry_wait_seconds = 5.0
                targets = list(self._retry_targets)
                self._retry_targets.clear()
                failed_targets = await self._backfill_capture_targets(targets)
                if self._deactivate_if_stale():
                    break
                self._retry_targets.update(failed_targets)
                delay = max(min(delay * 2, 300.0), self._backfill_retry_wait_seconds)
        except asyncio.CancelledError:
            raise
        finally:
            if self._retry_task is asyncio.current_task():
                self._retry_task = None
            if self._retry_targets and not self._closed and not self._disabled:
                self._schedule_backfill_retry(list(self._retry_targets))

    async def _backfill_capture_targets(self, targets: list[CaptureTarget]) -> list[CaptureTarget]:
        async with self._backfill_lock:
            return await self._backfill_capture_targets_locked(targets)

    async def _backfill_capture_targets_locked(self, targets: list[CaptureTarget]) -> list[CaptureTarget]:
        if not self.backfill.enabled or not targets or self._deactivate_if_stale():
            return []
        from telethon.tl.types import MessageService

        targets = _dedupe_capture_targets(targets)
        root_chat_ids = {target.chat_id for target in targets if target.topic_id == 0}
        failed_targets: list[CaptureTarget] = []
        for target in targets:
            if self._deactivate_if_stale():
                return []
            if target.topic_id and target.chat_id in root_chat_ids:
                continue
            policy = self._policy_for(target.chat_id, target.topic_id or None)
            if not policy.get("enabled", False):
                self.logger.info(
                    "Skipping backfill for disabled origin %s/%s/%s",
                    self.account_id,
                    target.chat_id,
                    target.topic_id,
                )
                continue
            history_scanned_through_id = 0
            backfill_head_message_id: int | None = None
            count = 0
            last_message_at: str | None = None
            cursor_status = ""
            try:
                cursor = self.store.get_capture_cursor(
                    SOURCE_TELEGRAM,
                    self.account_id,
                    target.chat_id,
                    target.topic_id,
                )
                history_scanned_through_id = (
                    int(cursor.get("history_scanned_through_id") or 0) if cursor else 0
                )
                last_message_at = cursor.get("last_message_at") if cursor else None
                cursor_status = str(cursor.get("backfill_status") or "") if cursor else ""
                backfill_head_message_id = await self._remote_history_head(target)
                if self._deactivate_if_stale():
                    return []
                migration_rescan_pending = cursor_status.startswith("migration_rescan")
                is_initial_backfill = not migration_rescan_pending and (
                    history_scanned_through_id == 0
                    and not (cursor and cursor.get("last_backfill_at"))
                )
                mode = (
                    "migration_rescan"
                    if migration_rescan_pending
                    else "initial" if is_initial_backfill else "catch_up"
                )
                self.logger.info(
                    "Backfilling account=%s chat=%s topic=%s scanned_through=%s head=%s mode=%s",
                    self.account_id,
                    target.chat_id,
                    target.topic_id,
                    history_scanned_through_id,
                    backfill_head_message_id,
                    mode,
                )
                if not self._save_backfill_cursor(
                    target,
                    history_scanned_through_id=history_scanned_through_id,
                    backfill_head_message_id=backfill_head_message_id,
                    status="migration_rescan_running" if migration_rescan_pending else "running",
                    error="",
                    count=0,
                    last_message_at=last_message_at,
                    raw_payload={
                        "mode": mode,
                        "head_message_id": backfill_head_message_id,
                    },
                ):
                    return []

                if is_initial_backfill and self.backfill.initial_limit > 0:
                    entries = await self._initial_history_messages(
                        target,
                        backfill_head_message_id,
                        MessageService,
                    )
                    if self._deactivate_if_stale():
                        self._unregister_backfill_entries(entries)
                        return []
                    page_high, page_count, page_last_message_at = await self._store_backfill_page(
                        entries,
                        MessageService,
                    )
                    if self._deactivate_if_stale():
                        return []
                    count += page_count
                    if page_high:
                        last_message_at = page_last_message_at or last_message_at
                    # The initial_limit is an intentional retention boundary. Once
                    # that newest window succeeds, future runs continue after this
                    # fixed head instead of walking older history unexpectedly.
                    history_scanned_through_id = backfill_head_message_id
                elif backfill_head_message_id <= history_scanned_through_id:
                    pass
                else:
                    page_size = self.backfill.catch_up_limit
                    limit_arg = page_size if page_size > 0 else 1000
                    while history_scanned_through_id < backfill_head_message_id:
                        if self._deactivate_if_stale():
                            return []
                        entries = await self._history_page(
                            target,
                            min_id=history_scanned_through_id,
                            max_id=backfill_head_message_id + 1,
                            limit=limit_arg,
                            message_service_type=MessageService,
                        )
                        if self._deactivate_if_stale():
                            self._unregister_backfill_entries(entries)
                            return []
                        if not entries:
                            history_scanned_through_id = backfill_head_message_id
                            break
                        page_high, page_count, page_last_message_at = await self._store_backfill_page(
                            entries,
                            MessageService,
                        )
                        if self._deactivate_if_stale():
                            return []
                        if page_high <= history_scanned_through_id:
                            raise RuntimeError("Telegram history page did not advance its cursor")
                        history_scanned_through_id = min(page_high, backfill_head_message_id)
                        count += page_count
                        last_message_at = page_last_message_at or last_message_at
                        if not self._save_backfill_cursor(
                            target,
                            history_scanned_through_id=history_scanned_through_id,
                            backfill_head_message_id=backfill_head_message_id,
                            status=(
                                "migration_rescan_running"
                                if migration_rescan_pending
                                else "running"
                            ),
                            error="",
                            count=count,
                            last_message_at=last_message_at,
                            raw_payload={
                                "mode": mode,
                                "head_message_id": backfill_head_message_id,
                                "page_size": limit_arg,
                            },
                        ):
                            return []
                        if len(entries) < limit_arg:
                            history_scanned_through_id = backfill_head_message_id
                            break

                if self._deactivate_if_stale():
                    return []
                if not self._save_backfill_cursor(
                    target,
                    history_scanned_through_id=history_scanned_through_id,
                    backfill_head_message_id=backfill_head_message_id,
                    status="completed",
                    error="",
                    count=count,
                    last_message_at=last_message_at,
                    completed=True,
                    raw_payload={
                        "count": count,
                        "head_message_id": backfill_head_message_id,
                        "history_scanned_through_id": history_scanned_through_id,
                    },
                ):
                    return []
                self.logger.info(
                    "Backfilled %s messages for account=%s chat=%s topic=%s",
                    count,
                    self.account_id,
                    target.chat_id,
                    target.topic_id,
                )
            except Exception as exc:
                if self._deactivate_if_stale():
                    return []
                error = classify_telegram_exception(
                    exc,
                    default_code="backfill_failed",
                    default_auth_state="authorized",
                )
                self.logger.warning(
                    "Backfill failed for account=%s chat=%s topic=%s: %s",
                    self.account_id,
                    target.chat_id,
                    target.topic_id,
                    error.message,
                )
                if not self._save_backfill_cursor(
                    target,
                    history_scanned_through_id=history_scanned_through_id,
                    backfill_head_message_id=backfill_head_message_id,
                    status=(
                        "migration_rescan_failed"
                        if cursor_status.startswith("migration_rescan")
                        else "failed"
                    ),
                    error=error.message,
                    count=count,
                    last_message_at=last_message_at,
                    raw_payload=error.to_public_dict(),
                ):
                    return []
                self._record_operation(
                    "backfill",
                    "failed",
                    subject_type="origin",
                    subject_id=_origin_subject_id(target),
                    error=error.to_public_dict(),
                )
                if error.code not in {"access_denied", "needs_login"}:
                    failed_targets.append(target)
                    if error.retry_after is not None:
                        self._backfill_retry_wait_seconds = max(
                            self._backfill_retry_wait_seconds,
                            float(error.retry_after),
                        )
        return failed_targets

    async def _remote_history_head(self, target: CaptureTarget) -> int:
        kwargs: dict[str, Any] = {"limit": 1}
        if target.topic_id:
            kwargs["reply_to"] = target.topic_id
        get_messages = getattr(self.client, "get_messages", None)
        if callable(get_messages):
            result = await get_messages(target.chat_id, **kwargs)
            messages = _coerce_messages(result)
        else:
            messages = []
            async for message in self.client.iter_messages(target.chat_id, **kwargs):
                messages.append(message)
        return max((int(message.id) for message in messages), default=0)

    async def _initial_history_messages(
        self,
        target: CaptureTarget,
        head_message_id: int,
        message_service_type: type[Any],
    ) -> list[tuple[Any, _InflightFetchState | None]]:
        limit = self.backfill.initial_limit
        limit_arg = None if limit <= 0 else limit
        kwargs: dict[str, Any] = {
            "max_id": head_message_id + 1,
            "limit": limit_arg,
        }
        if target.topic_id:
            kwargs["reply_to"] = target.topic_id
        collected: list[tuple[Any, _InflightFetchState | None]] = []
        try:
            iter_messages = getattr(self.client, "iter_messages", None)
            if callable(iter_messages):
                async for message in iter_messages(target.chat_id, **kwargs):
                    if int(message.id) <= head_message_id:
                        state = (
                            None
                            if isinstance(message, message_service_type)
                            else self._register_inflight_fetch(int(message.chat_id), int(message.id))
                        )
                        collected.append((message, state))
            else:
                result = await self.client.get_messages(target.chat_id, **kwargs)
                for message in _coerce_messages(result):
                    if int(message.id) <= head_message_id:
                        state = (
                            None
                            if isinstance(message, message_service_type)
                            else self._register_inflight_fetch(int(message.chat_id), int(message.id))
                        )
                        collected.append((message, state))
        except BaseException:
            self._unregister_backfill_entries(collected)
            raise
        collected.sort(key=lambda item: int(item[0].id))
        return collected

    async def _history_page(
        self,
        target: CaptureTarget,
        *,
        min_id: int,
        max_id: int,
        limit: int | None,
        message_service_type: type[Any],
    ) -> list[tuple[Any, _InflightFetchState | None]]:
        kwargs: dict[str, Any] = {
            "min_id": min_id,
            "max_id": max_id,
            "reverse": True,
            "limit": limit,
        }
        if target.topic_id:
            kwargs["reply_to"] = target.topic_id
        collected: list[tuple[Any, _InflightFetchState | None]] = []
        try:
            async for message in self.client.iter_messages(target.chat_id, **kwargs):
                if min_id < int(message.id) < max_id:
                    state = (
                        None
                        if isinstance(message, message_service_type)
                        else self._register_inflight_fetch(int(message.chat_id), int(message.id))
                    )
                    collected.append((message, state))
        except BaseException:
            self._unregister_backfill_entries(collected)
            raise
        return collected

    async def _store_backfill_page(
        self,
        entries: list[tuple[Any, _InflightFetchState | None]],
        message_service_type: type[Any],
    ) -> tuple[int, int, str | None]:
        page_high = 0
        stored_count = 0
        last_message_at: str | None = None
        try:
            for message, fetch_state in entries:
                if self._closed or self._disabled:
                    break
                page_high = max(page_high, int(message.id))
                if isinstance(message, message_service_type):
                    continue
                stored = await self._store_message(
                    message,
                    event_type="backfill",
                    fetch_state=fetch_state,
                )
                if stored:
                    stored_count += 1
                    last_message_at = to_iso(getattr(message, "date", None)) or last_message_at
        finally:
            self._unregister_backfill_entries(entries)
        return page_high, stored_count, last_message_at

    def _save_backfill_cursor(
        self,
        target: CaptureTarget,
        *,
        history_scanned_through_id: int,
        backfill_head_message_id: int | None,
        status: str,
        error: str,
        count: int,
        last_message_at: str | None,
        raw_payload: dict[str, Any],
        completed: bool = False,
    ) -> bool:
        now = utc_now_iso()
        wrote = self.store.upsert_capture_cursor(
            CaptureCursorRecord(
                source=SOURCE_TELEGRAM,
                account_id=self.account_id,
                origin_id=target.chat_id,
                topic_id=target.topic_id,
                last_message_id=0,
                history_scanned_through_id=history_scanned_through_id,
                last_message_at=last_message_at,
                last_backfill_at=now if completed else None,
                backfill_head_message_id=backfill_head_message_id,
                backfill_status=status,
                backfill_error=error,
                backfill_count=count,
                updated_at=now,
                raw_json=json.dumps(raw_payload, ensure_ascii=False),
            ),
            expected_generation=self._account_generation,
        )
        if not wrote:
            self._mark_stale()
        return wrote


def _coerce_messages(value: Any) -> list[Any]:
    if value is None:
        return []
    if hasattr(value, "id"):
        return [value]
    try:
        return [item for item in value if item is not None]
    except TypeError:
        return [value]

def _seconds_until_iso(iso_timestamp: str) -> float:
    try:
        target = datetime.fromisoformat(iso_timestamp)
        if target.tzinfo is None:
            target = target.replace(tzinfo=dt_timezone.utc)
        delta = (target - datetime.now(dt_timezone.utc)).total_seconds()
        return max(0.0, delta)
    except ValueError:
        return 0.0
