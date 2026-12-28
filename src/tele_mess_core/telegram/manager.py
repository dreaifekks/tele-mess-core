from __future__ import annotations

import asyncio
from concurrent.futures import TimeoutError as FutureTimeoutError
import functools
import logging
from pathlib import Path
import threading
import time
from typing import Any, Callable
import uuid

from tele_mess_core.archive import ArchiveStore
from tele_mess_core.config import AppConfig, TelegramAccountConfig, resolve_account_config, stored_account_config
from tele_mess_core.models import SOURCE_TELEGRAM
from tele_mess_core.telegram.account_runtime import (
    ClientFactory,
    DEFAULT_DELIVERY_TIMEOUT_SECONDS,
    DEFAULT_MANAGEMENT_TIMEOUT_SECONDS,
    MANAGEMENT_OPERATIONS,
    TelegramAccountRuntime,
)
from tele_mess_core.telegram.ingest import TelegramArchiveService, _await_shielded_task, _run_cleanup_in_thread


INGEST_RETRY_INITIAL_SECONDS = 1.0
CONNECTION_RETRY_INITIAL_SECONDS = 1.0


class TelegramRuntimeManager:
    """Bridge threaded HTTP callers to account runtimes on the main event loop."""

    def __init__(
        self,
        config: AppConfig,
        store: ArchiveStore,
        *,
        client_factory: ClientFactory | None = None,
        call_timeout: float = 300.0,
        ingest: bool = True,
        connect_wait_seconds: float = 5.0,
        management_timeout_seconds: float = DEFAULT_MANAGEMENT_TIMEOUT_SECONDS,
        delivery_timeout_seconds: float = DEFAULT_DELIVERY_TIMEOUT_SECONDS,
        account_ids: set[str] | None = None,
    ) -> None:
        """Run one client per account; with ingest=False the clients serve commands without archiving."""
        self.config = config
        self.store = store
        self.client_factory = client_factory or _default_client_factory
        self.call_timeout = call_timeout
        self.ingest = ingest
        self.connect_wait_seconds = max(0.0, float(connect_wait_seconds))
        self.management_timeout_seconds = max(0.05, float(management_timeout_seconds))
        self.delivery_timeout_seconds = max(0.05, float(delivery_timeout_seconds))
        self._account_ids = set(account_ids) if account_ids is not None else None
        self.logger = logging.getLogger(__name__)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread_id: int | None = None
        self._stopping = False
        self._runtimes: dict[str, TelegramAccountRuntime] = {}
        self._stopping_runtimes: dict[str, set[asyncio.Task[None]]] = {}
        self._account_deletion_lock = threading.Lock()
        self._deleting_accounts: dict[str, set[str]] = {}
        self._deletion_events: dict[str, asyncio.Event] = {}
        self._media_cleanup_wakeup: asyncio.Event | None = None
        self._media_cleanup_task: asyncio.Task[None] | None = None
        self._media_cleanup_stop = threading.Event()
        self._media_cleanup_inflight: tuple[threading.Event, asyncio.Event] | None = None

    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._loop_thread_id = threading.get_ident()
        self._stopping = False
        self._media_cleanup_stop.clear()
        self._media_cleanup_wakeup = asyncio.Event()
        configs = {item.account_id: item for item in self.config.telegram.accounts}
        for item in self.store.list_management_accounts():
            if item.get("source") == SOURCE_TELEGRAM and item["account_id"] not in configs:
                configs[item["account_id"]] = stored_account_config(self.config, item)
        for account in configs.values():
            if self._account_ids is not None and account.account_id not in self._account_ids:
                continue
            await self._register_account(account)
        self._media_cleanup_task = asyncio.create_task(
            self._run_deleted_account_media_cleanup(),
            name="telegram-deleted-account-media-cleanup",
        )

    async def stop(self) -> None:
        self._stopping = True
        self._media_cleanup_stop.set()
        with self._account_deletion_lock:
            for event in self._deletion_events.values():
                event.set()
        wakeup = self._media_cleanup_wakeup
        if wakeup is not None:
            wakeup.set()
        cleanup_task = self._media_cleanup_task
        if cleanup_task is not None:
            if not cleanup_task.done():
                cleanup_task.cancel()
            await _await_shielded_task(cleanup_task)
            if self._media_cleanup_task is cleanup_task and cleanup_task.done():
                self._media_cleanup_task = None
        inflight = self._media_cleanup_inflight
        if inflight is not None:
            thread_done, async_done = inflight
            if not thread_done.is_set():
                await async_done.wait()
            if thread_done.is_set() and self._media_cleanup_inflight is inflight:
                self._media_cleanup_inflight = None
        while self._runtimes or self._stopping_runtimes:
            for account_id, runtime in list(self._runtimes.items()):
                if self._runtimes.get(account_id) is runtime:
                    del self._runtimes[account_id]
                    self._start_stop_runtime(account_id, runtime)
            for tasks in list(self._stopping_runtimes.values()):
                for stop_task in list(tasks):
                    await _await_shielded_task(stop_task)
        self._media_cleanup_wakeup = None
        self._loop = None
        self._loop_thread_id = None

    def trigger_media_cleanup(self) -> None:
        """Wake account-independent cleanup for deleted-account staging dirs and pending paths."""
        if self._media_cleanup_stop.is_set():
            return
        loop = self._loop
        wakeup = self._media_cleanup_wakeup
        if loop is None or loop.is_closed() or wakeup is None:
            return
        if threading.get_ident() == self._loop_thread_id:
            wakeup.set()
        else:
            loop.call_soon_threadsafe(wakeup.set)

    async def _run_deleted_account_media_cleanup(self) -> None:
        retry_count = 0
        retry_cap = 8
        loop = asyncio.get_running_loop()
        try:
            while not self._media_cleanup_stop.is_set():
                wakeup = self._media_cleanup_wakeup
                if wakeup is not None:
                    wakeup.clear()
                stale_seconds = max(0.0, float(self.config.telegram.media_download.stale_seconds))
                active_ids = set(self._runtimes.keys())
                has_remaining = False
                thread_done = threading.Event()
                async_done = asyncio.Event()
                inflight = (thread_done, async_done)
                self._media_cleanup_inflight = inflight
                cleanup_fn = functools.partial(
                    self.store.cleanup_deleted_account_media_artifacts,
                    source=SOURCE_TELEGRAM,
                    stale_seconds=stale_seconds,
                    active_account_ids=active_ids,
                    stop_event=self._media_cleanup_stop,
                )
                future = loop.run_in_executor(
                    None,
                    _run_cleanup_in_thread,
                    loop,
                    cleanup_fn,
                    thread_done,
                    async_done,
                )
                try:
                    has_remaining = await asyncio.shield(future)
                except asyncio.CancelledError:
                    self._media_cleanup_stop.set()
                    if not thread_done.is_set():
                        await async_done.wait()
                    raise
                except Exception as exc:
                    has_remaining = True
                    self.logger.warning("Failed to clean up deleted-account media artifacts: %s", exc)
                finally:
                    if thread_done.is_set() and self._media_cleanup_inflight is inflight:
                        self._media_cleanup_inflight = None
                if self._media_cleanup_stop.is_set():
                    return
                if has_remaining:
                    configured_base = float(self.config.telegram.media_download.retry_delay_seconds)
                    base_delay = max(0.05, min(configured_base, 5.0)) if configured_base > 0 else 0.05
                    delay = min(base_delay * (2 ** min(retry_count, retry_cap)), 60.0)
                    retry_count = min(retry_count + 1, retry_cap)
                else:
                    retry_count = 0
                    delay = 300.0
                if wakeup is None or self._media_cleanup_stop.is_set():
                    return
                try:
                    await asyncio.wait_for(wakeup.wait(), timeout=delay)
                    retry_count = 0
                except TimeoutError:
                    continue
        except asyncio.CancelledError:
            raise

    def call(
        self,
        account_id: str,
        operation: str,
        *,
        cancel_event: threading.Event | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        loop = self._require_loop()
        if threading.get_ident() == self._loop_thread_id:
            raise RuntimeError("Use execute() when calling TelegramRuntimeManager from its event loop")
        future = asyncio.run_coroutine_threadsafe(self.execute(account_id, operation, **kwargs), loop)
        try:
            return self._wait_for_future(future, operation=operation, cancel_event=cancel_event)
        except TimeoutError as exc:
            if operation in MANAGEMENT_OPERATIONS:
                runtime = self._runtimes.get(account_id)
                if runtime is not None:
                    return runtime._offline_result(operation, error=exc, **kwargs)
            raise

    def notify(self, account_id: str, operation: str, **kwargs: Any) -> None:
        loop = self._require_loop()
        future = asyncio.run_coroutine_threadsafe(self.execute(account_id, operation, **kwargs), loop)

        def done(completed: Any) -> None:
            try:
                completed.result()
            except Exception:
                self.logger.exception(
                    "Background Telegram runtime operation failed: account=%s operation=%s",
                    account_id,
                    operation,
                )

        future.add_done_callback(done)

    def begin_account_deletion(self, account_id: str) -> str:
        """Block implicit or concurrent registrations for account_id until deletion commits."""
        token = uuid.uuid4().hex
        with self._account_deletion_lock:
            self._deleting_accounts.setdefault(account_id, set()).add(token)
        return token

    def end_account_deletion(self, account_id: str, token: str) -> None:
        """Release the deletion gate for account_id and wake any waiting callers."""
        event: asyncio.Event | None = None
        with self._account_deletion_lock:
            tokens = self._deleting_accounts.get(account_id)
            if tokens is not None:
                tokens.discard(token)
                if not tokens:
                    self._deleting_accounts.pop(account_id, None)
                    event = self._deletion_events.pop(account_id, None)
        if event is None:
            return
        loop = self._loop
        if loop is None or loop.is_closed():
            return
        if threading.get_ident() == self._loop_thread_id:
            event.set()
        else:
            loop.call_soon_threadsafe(event.set)

    def _deletion_wait_event(self, account_id: str) -> asyncio.Event | None:
        with self._account_deletion_lock:
            if not self._deleting_accounts.get(account_id):
                return None
            event = self._deletion_events.get(account_id)
            if event is None:
                event = asyncio.Event()
                self._deletion_events[account_id] = event
            return event

    async def execute(self, account_id: str, operation: str, **kwargs: Any) -> dict[str, Any]:
        if self._stopping:
            raise RuntimeError("Telegram runtime manager is stopping")
        runtime = await self._ensure_runtime(account_id)
        return await runtime.execute(operation, **kwargs)

    async def _ensure_runtime(self, account_id: str) -> TelegramAccountRuntime:
        while True:
            if self._stopping:
                raise RuntimeError("Telegram runtime manager is stopping")
            wait_event = self._deletion_wait_event(account_id)
            if wait_event is not None:
                await wait_event.wait()
                continue
            runtime = self._runtimes.get(account_id)
            if runtime is not None:
                return runtime
            stopping = list(self._stopping_runtimes.get(account_id) or ())
            if stopping:
                for stop_task in stopping:
                    await asyncio.shield(stop_task)
                continue
            config = resolve_account_config(self.config, self.store, account_id)
            return await self._register_account(
                config,
                config_resolver=lambda: resolve_account_config(self.config, self.store, account_id),
            )

    def register_account(self, config: TelegramAccountConfig) -> dict[str, Any]:
        if self._stopping:
            raise RuntimeError("Telegram runtime manager is stopping")
        loop = self._require_loop()
        future = asyncio.run_coroutine_threadsafe(self._register_account(config), loop)
        runtime = self._wait_for_future(future)
        return runtime.status()

    def unregister_account(self, account_id: str) -> dict[str, Any]:
        loop = self._require_loop()
        future = asyncio.run_coroutine_threadsafe(self._unregister_account(account_id), loop)
        return self._wait_for_future(future)

    def statuses(self) -> list[dict[str, Any]]:
        return [runtime.status() for runtime in self._runtimes.values()]

    def bump_auth_state_epoch(self, account_id: str) -> None:
        runtime = self._runtimes.get(account_id)
        if runtime is not None:
            runtime._next_auth_state_epoch()

    def _start_stop_runtime(
        self,
        account_id: str,
        runtime: TelegramAccountRuntime,
    ) -> asyncio.Task[None]:
        async def _run_stop() -> None:
            try:
                await runtime.stop()
            finally:
                tasks = self._stopping_runtimes.get(account_id)
                if tasks is not None:
                    tasks.discard(stop_task)
                    if not tasks:
                        self._stopping_runtimes.pop(account_id, None)

        stop_task = asyncio.create_task(_run_stop(), name=f"telegram-stop-{account_id}")
        self._stopping_runtimes.setdefault(account_id, set()).add(stop_task)
        return stop_task

    async def _register_account(
        self,
        config: TelegramAccountConfig,
        *,
        config_resolver: Callable[[], TelegramAccountConfig] | None = None,
    ) -> TelegramAccountRuntime:
        account_id = config.account_id
        current_config = config
        while True:
            if self._stopping:
                raise RuntimeError("Telegram runtime manager is stopping")
            wait_event = self._deletion_wait_event(account_id)
            if wait_event is not None:
                await wait_event.wait()
                if config_resolver is not None:
                    current_config = config_resolver()
                continue
            existing = self._runtimes.get(account_id)
            if existing is not None:
                return existing
            stopping = list(self._stopping_runtimes.get(account_id) or ())
            if stopping:
                for stop_task in stopping:
                    await asyncio.shield(stop_task)
                if config_resolver is not None:
                    current_config = config_resolver()
                continue
            runtime = TelegramAccountRuntime(
                current_config,
                self.config,
                self.store,
                client_factory=self.client_factory,
                ingest=self.ingest,
                connect_wait_seconds=self.connect_wait_seconds,
                management_timeout_seconds=self.management_timeout_seconds,
                delivery_timeout_seconds=self.delivery_timeout_seconds,
            )
            with self._account_deletion_lock:
                if self._stopping:
                    raise RuntimeError("Telegram runtime manager is stopping")
                if self._deleting_accounts.get(account_id):
                    wait_event = self._deletion_events.get(account_id)
                    if wait_event is None:
                        wait_event = asyncio.Event()
                        self._deletion_events[account_id] = wait_event
                else:
                    existing = self._runtimes.get(account_id)
                    if existing is not None:
                        return existing
                    if self._stopping_runtimes.get(account_id):
                        wait_event = None
                        retry_stopping = True
                    else:
                        self._runtimes[account_id] = runtime
                        retry_stopping = False
                        wait_event = None
            if wait_event is not None:
                await wait_event.wait()
                if config_resolver is not None:
                    current_config = config_resolver()
                continue
            if retry_stopping:
                continue
            await runtime.start()
            return runtime

    async def _unregister_account(self, account_id: str) -> dict[str, Any]:
        runtime = self._runtimes.pop(account_id, None)
        if runtime is not None:
            self._start_stop_runtime(account_id, runtime)
        tasks = list(self._stopping_runtimes.get(account_id) or ())
        if not tasks:
            return {"account_id": account_id, "stopped": False}
        for stop_task in tasks:
            await asyncio.shield(stop_task)
        return {"account_id": account_id, "stopped": True}

    def _require_loop(self) -> asyncio.AbstractEventLoop:
        if self._loop is None or self._loop.is_closed():
            raise RuntimeError("Telegram runtime manager is not running")
        return self._loop

    def _wait_for_future(
        self,
        future: Any,
        *,
        operation: str = "operation",
        cancel_event: threading.Event | None = None,
    ) -> Any:
        deadline = time.monotonic() + self.call_timeout
        try:
            while True:
                if future.done():
                    return future.result()
                if cancel_event is not None and cancel_event.is_set():
                    raise RuntimeError(f"Telegram runtime {operation} canceled while waiting")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"Telegram runtime {operation} timed out after {self.call_timeout:g} seconds"
                    )
                try:
                    return future.result(timeout=min(0.1, remaining))
                except FutureTimeoutError:
                    continue
        except BaseException:
            future.cancel()
            raise


def _default_client_factory(config: TelegramAccountConfig) -> Any:
    from telethon import TelegramClient

    config.session_dir.mkdir(parents=True, exist_ok=True)
    session_file = config.session_dir / config.session_name
    return TelegramClient(
        str(session_file),
        config.api_id,
        config.api_hash,
        catch_up=True,
        sequential_updates=True,
    )
