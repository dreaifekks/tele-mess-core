from __future__ import annotations

import json
from http.client import HTTPConnection
import tempfile
import time
import unittest
from unittest.mock import Mock
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

from tele_mess_core.archive import ArchiveStore
from tele_mess_core.config import (
    AppConfig,
    DailyAiConfig,
    DailyPackagingConfig,
    LoggingConfig,
    ServerConfig,
    StorageConfig,
    TelegramAccountConfig,
    TelegramConfig,
)
from tele_mess_core.models import (
    AccountRecord,
    CaptureCursorRecord,
    ChatRecord,
    DailyMessagePointRecord,
    DailyPackageRunRecord,
    DailySummaryRunRecord,
    MediaFileRecord,
    MessageRecord,
    OperationEventRecord,
    SOURCE_TELEGRAM,
    utc_now_iso,
)
from tele_mess_core.daily_jobs import DailyJobWorker
from tele_mess_core.server import SyncApiServer
from tele_mess_core.server.api import (
    MAX_JSON_BODY_BYTES,
    _account_config,
    _auth_status,
    _discover_origins,
    _refresh_participants,
    _request_auth_code,
    _submit_auth_code,
)
from tele_mess_core.server.contracts import API_CONTRACT_HASH, API_CONTRACT_VERSION, API_ENDPOINTS


class TelegramOperationSourceTest(unittest.TestCase):
    def test_telegram_operations_reject_other_sources(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = ArchiveStore(Path(tmp) / "archive.db")
            store.initialize()
            store.upsert_account(
                AccountRecord(source=SOURCE_TELEGRAM, account_id="shared-id", display_name="Shared", kind="telegram")
            )
            config = AppConfig(
                storage=StorageConfig(data_dir=Path(tmp), database=Path(tmp) / "archive.db"),
                telegram=TelegramConfig(
                    accounts=[
                        TelegramAccountConfig(
                            account_id="main", api_id=1, api_hash="hash", session_name="main", session_dir=Path(tmp)
                        )
                    ]
                ),
                server=ServerConfig(token="secret"),
                logging=LoggingConfig(file=None),
            )
            payload = {"source": "other", "account_id": "shared-id", "phone": "+1", "code": "1", "origin_id": -1}
            for operation in (_auth_status, _request_auth_code, _submit_auth_code, _discover_origins, _refresh_participants):
                with self.subTest(operation=operation.__name__):
                    runtime = Mock()
                    with self.assertRaisesRegex(ValueError, "source"):
                        operation(payload, runtime)
                    runtime.call.assert_not_called()
            store.close()

    def test_offline_runtime_returns_http_200_structured_errors(self) -> None:
        import asyncio
        import threading
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        class OfflineClient:
            async def connect(self) -> None:
                raise ConnectionError("network unreachable")

            async def disconnect(self) -> None:
                return None

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = ArchiveStore(root / "archive.db")
            store.initialize()
            account = TelegramAccountConfig(
                account_id="main",
                api_id=1,
                api_hash="hash",
                session_name="main",
                session_dir=root / "sessions",
            )
            config = AppConfig(
                storage=StorageConfig(data_dir=root, database=root / "archive.db"),
                telegram=TelegramConfig(accounts=[account]),
                server=ServerConfig(token="secret"),
                logging=LoggingConfig(file=None),
            )
            runtime = TelegramRuntimeManager(
                config,
                store,
                client_factory=lambda _cfg: OfflineClient(),
                ingest=False,
                connect_wait_seconds=1.0,
            )
            loop = asyncio.new_event_loop()
            started = threading.Event()

            def run_loop() -> None:
                asyncio.set_event_loop(loop)
                loop.run_until_complete(runtime.start())
                started.set()
                loop.run_forever()
                loop.run_until_complete(runtime.stop())
                loop.close()

            thread = threading.Thread(target=run_loop, daemon=True)
            thread.start()
            started.wait(2)
            api = SyncApiServer(store, "127.0.0.1", 0, token="secret", config=config, telegram_runtime=runtime)
            api.start_background()
            try:
                assert api._httpd is not None
                port = api._httpd.server_address[1]

                def post(path: str, body: dict) -> tuple[int, dict]:
                    req = Request(
                        f"http://127.0.0.1:{port}{path}",
                        data=json.dumps(body).encode("utf-8"),
                        method="POST",
                    )
                    req.add_header("Authorization", "Bearer secret")
                    req.add_header("Content-Type", "application/json")
                    with urlopen(req, timeout=3) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))

                status, auth_payload = post("/manage/accounts/auth/status", {"account_id": "main"})
                self.assertEqual(status, 200)
                self.assertFalse(auth_payload["item"]["authorized"])
                self.assertEqual(auth_payload["item"]["auth_state"], "auth_failed")
                self.assertEqual(auth_payload["item"]["error"]["code"], "auth_status_failed")

                status, discover_payload = post("/manage/discover-origins", {"account_id": "main"})
                self.assertEqual(status, 200)
                self.assertFalse(discover_payload["item"]["authorized"])
                self.assertEqual(discover_payload["item"]["status"], "failed")
                self.assertEqual(discover_payload["item"]["errors"][0]["code"], "discover_origins_failed")

                status, part_payload = post("/manage/participants/refresh", {"account_id": "main", "origin_id": -1001})
                self.assertEqual(status, 200)
                self.assertFalse(part_payload["item"]["authorized"])
                self.assertEqual(part_payload["item"]["status"], "failed")
                self.assertEqual(part_payload["item"]["errors"][0]["code"], "refresh_participants_failed")
            finally:
                api.stop()
                loop.call_soon_threadsafe(loop.stop)
                thread.join(timeout=3)
                store.close()

    def test_hung_rpc_returns_http_200_structured_errors_and_recovers_after_reconnect(self) -> None:
        import asyncio
        import threading
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        should_hang = {"value": True}

        class ToggleClient:
            async def connect(self) -> None:
                return None

            async def disconnect(self) -> None:
                return None

            async def is_user_authorized(self) -> bool:
                if should_hang["value"]:
                    await asyncio.Future()
                return True

            async def get_me(self) -> object:
                class Me:
                    id = 777
                    username = "recovered"
                    first_name = "Recovered"
                    last_name = None

                return Me()

            async def send_code_request(self, phone: str) -> object:
                await asyncio.Future()

            async def sign_in(self, *args: object, **kwargs: object) -> object:
                await asyncio.Future()

            async def iter_dialogs(self) -> object:
                if False:
                    yield None

            async def get_entity(self, origin_id: int) -> object:
                await asyncio.Future()

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = ArchiveStore(root / "archive.db")
            store.initialize()
            account = TelegramAccountConfig(
                account_id="main",
                api_id=1,
                api_hash="hash",
                session_name="main",
                session_dir=root / "sessions",
            )
            config = AppConfig(
                storage=StorageConfig(data_dir=root, database=root / "archive.db"),
                telegram=TelegramConfig(accounts=[account]),
                server=ServerConfig(token="secret"),
                logging=LoggingConfig(file=None),
            )
            runtime = TelegramRuntimeManager(
                config,
                store,
                client_factory=lambda _cfg: ToggleClient(),
                ingest=False,
                connect_wait_seconds=0.3,
                management_timeout_seconds=0.15,
            )
            loop = asyncio.new_event_loop()
            started = threading.Event()

            def run_loop() -> None:
                asyncio.set_event_loop(loop)
                loop.run_until_complete(runtime.start())
                started.set()
                loop.run_forever()
                loop.run_until_complete(runtime.stop())
                loop.close()

            thread = threading.Thread(target=run_loop, daemon=True)
            thread.start()
            started.wait(2)
            api = SyncApiServer(store, "127.0.0.1", 0, token="secret", config=config, telegram_runtime=runtime)
            api.start_background()
            try:
                assert api._httpd is not None
                port = api._httpd.server_address[1]

                def post(path: str, body: dict) -> tuple[int, dict]:
                    req = Request(
                        f"http://127.0.0.1:{port}{path}",
                        data=json.dumps(body).encode("utf-8"),
                        method="POST",
                    )
                    req.add_header("Authorization", "Bearer secret")
                    req.add_header("Content-Type", "application/json")
                    with urlopen(req, timeout=3) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))

                # All 5 management endpoints return HTTP 200 structured errors on hung RPC.
                status, auth_payload = post("/manage/accounts/auth/status", {"account_id": "main"})
                self.assertEqual(status, 200)
                self.assertEqual(auth_payload["item"]["error"]["code"], "auth_status_failed")

                status, req_payload = post("/manage/accounts/auth/request-code", {"account_id": "main", "phone": "+1000"})
                self.assertEqual(status, 200)
                self.assertEqual(req_payload["item"]["error"]["code"], "request_code_failed")

                status, sub_payload = post(
                    "/manage/accounts/auth/submit-code",
                    {"account_id": "main", "phone": "+1000", "code": "12345"},
                )
                self.assertEqual(status, 200)
                self.assertEqual(sub_payload["item"]["error"]["code"], "submit_code_failed")

                status, disc_payload = post("/manage/discover-origins", {"account_id": "main"})
                self.assertEqual(status, 200)
                self.assertEqual(disc_payload["item"]["errors"][0]["code"], "discover_origins_failed")

                status, part_payload = post("/manage/participants/refresh", {"account_id": "main", "origin_id": -1001})
                self.assertEqual(status, 200)
                self.assertEqual(part_payload["item"]["errors"][0]["code"], "refresh_participants_failed")

                # Once the network recovers, the same runtime reconnects and succeeds.
                should_hang["value"] = False
                status, recovered = post("/manage/accounts/auth/status", {"account_id": "main"})
                self.assertEqual(status, 200)
                self.assertTrue(recovered["item"]["authorized"])
                self.assertEqual(recovered["item"]["auth_state"], "authorized")
            finally:
                api.stop()
                loop.call_soon_threadsafe(loop.stop)
                thread.join(timeout=3)
                store.close()

    def test_offline_endpoints_return_http_200_even_when_sqlite_write_is_locked(self) -> None:
        import asyncio
        import sqlite3
        import threading
        from unittest.mock import patch
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        class OfflineClient:
            async def connect(self) -> None:
                raise ConnectionError("network unreachable")

            async def disconnect(self) -> None:
                return None

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = ArchiveStore(root / "archive.db")
            store.initialize()
            account = TelegramAccountConfig(
                account_id="main",
                api_id=1,
                api_hash="hash",
                session_name="main",
                session_dir=root / "sessions",
            )
            config = AppConfig(
                storage=StorageConfig(data_dir=root, database=root / "archive.db"),
                telegram=TelegramConfig(accounts=[account]),
                server=ServerConfig(token="secret"),
                logging=LoggingConfig(file=None),
            )
            runtime = TelegramRuntimeManager(
                config,
                store,
                client_factory=lambda _cfg: OfflineClient(),
                ingest=False,
                connect_wait_seconds=0.2,
                management_timeout_seconds=0.5,
            )
            loop = asyncio.new_event_loop()
            started = threading.Event()

            def run_loop() -> None:
                asyncio.set_event_loop(loop)
                loop.run_until_complete(runtime.start())
                started.set()
                loop.run_forever()
                loop.run_until_complete(runtime.stop())
                loop.close()

            thread = threading.Thread(target=run_loop, daemon=True)
            thread.start()
            started.wait(2)
            api = SyncApiServer(store, "127.0.0.1", 0, token="secret", config=config, telegram_runtime=runtime)
            api.start_background()
            try:
                assert api._httpd is not None
                port = api._httpd.server_address[1]

                def post(path: str, body: dict) -> tuple[int, dict]:
                    req = Request(
                        f"http://127.0.0.1:{port}{path}",
                        data=json.dumps(body).encode("utf-8"),
                        method="POST",
                    )
                    req.add_header("Authorization", "Bearer secret")
                    req.add_header("Content-Type", "application/json")
                    with urlopen(req, timeout=3) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))

                def raise_locked(*_args: object, **_kwargs: object) -> None:
                    raise sqlite3.OperationalError("database is locked")

                with (
                    patch.object(store, "upsert_account_auth", side_effect=raise_locked),
                    patch.object(store, "add_operation_event", side_effect=raise_locked),
                ):
                    for path, body, expected_key, expected_code in (
                        ("/manage/accounts/auth/status", {"account_id": "main"}, "error", "auth_status_failed"),
                        (
                            "/manage/accounts/auth/request-code",
                            {"account_id": "main", "phone": "+1000"},
                            "error",
                            "request_code_failed",
                        ),
                        (
                            "/manage/accounts/auth/submit-code",
                            {"account_id": "main", "phone": "+1000", "code": "12345"},
                            "error",
                            "submit_code_failed",
                        ),
                        ("/manage/discover-origins", {"account_id": "main"}, "errors", "discover_origins_failed"),
                        (
                            "/manage/participants/refresh",
                            {"account_id": "main", "origin_id": -1001},
                            "errors",
                            "refresh_participants_failed",
                        ),
                    ):
                        status, payload = post(path, body)
                        self.assertEqual(status, 200)
                        if expected_key == "error":
                            self.assertEqual(payload["item"]["error"]["code"], expected_code)
                        else:
                            self.assertEqual(payload["item"]["errors"][0]["code"], expected_code)
            finally:
                api.stop()
                loop.call_soon_threadsafe(loop.stop)
                thread.join(timeout=3)
                store.close()

    def test_offline_http_budget_not_blocked_by_slow_supervisor_sqlite_write(self) -> None:
        import asyncio
        import sqlite3
        import threading
        import time
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        class OfflineClient:
            async def connect(self) -> None:
                raise ConnectionError("network unreachable")

            async def disconnect(self) -> None:
                return None

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "archive.db"
            store = ArchiveStore(db_path)
            store.initialize()
            account = TelegramAccountConfig(
                account_id="main",
                api_id=1,
                api_hash="hash",
                session_name="main",
                session_dir=root / "sessions",
            )
            config = AppConfig(
                storage=StorageConfig(data_dir=root, database=db_path),
                telegram=TelegramConfig(accounts=[account]),
                server=ServerConfig(token="secret"),
                logging=LoggingConfig(file=None),
            )
            blocker = sqlite3.connect(str(db_path), isolation_level=None, check_same_thread=False)
            blocker.execute("BEGIN IMMEDIATE")
            runtime = TelegramRuntimeManager(
                config,
                store,
                client_factory=lambda _cfg: OfflineClient(),
                ingest=False,
                connect_wait_seconds=0.06,
                management_timeout_seconds=0.1,
            )
            loop = asyncio.new_event_loop()
            started = threading.Event()

            def run_loop() -> None:
                asyncio.set_event_loop(loop)
                loop.run_until_complete(runtime.start())
                started.set()
                loop.run_forever()
                loop.run_until_complete(runtime.stop())
                loop.close()

            thread = threading.Thread(target=run_loop, daemon=True)
            thread.start()
            started.wait(2)
            api = SyncApiServer(store, "127.0.0.1", 0, token="secret", config=config, telegram_runtime=runtime)
            api.start_background()
            try:
                assert api._httpd is not None
                port = api._httpd.server_address[1]
                req = Request(
                    f"http://127.0.0.1:{port}/manage/accounts/auth/status",
                    data=json.dumps({"account_id": "main"}).encode("utf-8"),
                    method="POST",
                )
                req.add_header("Authorization", "Bearer secret")
                req.add_header("Content-Type", "application/json")
                started_at = time.monotonic()
                with urlopen(req, timeout=2) as resp:
                    elapsed = time.monotonic() - started_at
                    status = resp.status
                    payload = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(status, 200)
                self.assertEqual(payload["item"]["error"]["code"], "auth_status_failed")
                # Even while SQLite is write-locked by another connection, HTTP response stays fast.
                self.assertLess(elapsed, 0.25)
            finally:
                blocker.execute("ROLLBACK")
                blocker.close()
                api.stop()
                loop.call_soon_threadsafe(loop.stop)
                thread.join(timeout=3)
                store.close()

    def test_connected_rpc_disconnect_not_blocked_by_sqlite_write_lock(self) -> None:
        import asyncio
        import sqlite3
        import threading
        import time
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        auth_calls = {"count": 0}

        class DropOnRpcClient:
            async def connect(self) -> None:
                return None

            async def disconnect(self) -> None:
                return None

            async def is_user_authorized(self) -> bool:
                auth_calls["count"] += 1
                if auth_calls["count"] == 1:
                    return False
                raise ConnectionError("connection lost mid-rpc")

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "archive.db"
            store = ArchiveStore(db_path)
            store.initialize()
            account = TelegramAccountConfig(
                account_id="main",
                api_id=1,
                api_hash="hash",
                session_name="main",
                session_dir=root / "sessions",
            )
            config = AppConfig(
                storage=StorageConfig(data_dir=root, database=db_path),
                telegram=TelegramConfig(accounts=[account]),
                server=ServerConfig(token="secret"),
                logging=LoggingConfig(file=None),
            )
            runtime = TelegramRuntimeManager(
                config,
                store,
                client_factory=lambda _cfg: DropOnRpcClient(),
                ingest=False,
                connect_wait_seconds=0.5,
                management_timeout_seconds=0.1,
            )
            loop = asyncio.new_event_loop()
            started = threading.Event()

            def run_loop() -> None:
                asyncio.set_event_loop(loop)
                loop.run_until_complete(runtime.start())
                started.set()
                loop.run_forever()
                loop.run_until_complete(runtime.stop())
                loop.close()

            thread = threading.Thread(target=run_loop, daemon=True)
            thread.start()
            started.wait(2)
            # Wait until client is connected and ready before locking SQLite.
            for _ in range(50):
                if runtime.statuses() and runtime.statuses()[0]["connected"] and auth_calls["count"] >= 1:
                    break
                time.sleep(0.01)
            blocker = sqlite3.connect(str(db_path), isolation_level=None, check_same_thread=False)
            blocker.execute("BEGIN IMMEDIATE")
            api = SyncApiServer(store, "127.0.0.1", 0, token="secret", config=config, telegram_runtime=runtime)
            api.start_background()
            try:
                assert api._httpd is not None
                port = api._httpd.server_address[1]
                req = Request(
                    f"http://127.0.0.1:{port}/manage/accounts/auth/status",
                    data=json.dumps({"account_id": "main"}).encode("utf-8"),
                    method="POST",
                )
                req.add_header("Authorization", "Bearer secret")
                req.add_header("Content-Type", "application/json")
                started_at = time.monotonic()
                with urlopen(req, timeout=2) as resp:
                    elapsed = time.monotonic() - started_at
                    status = resp.status
                    payload = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(status, 200)
                self.assertEqual(payload["item"]["error"]["code"], "auth_status_failed")
                self.assertLess(elapsed, 0.25)
            finally:
                blocker.execute("ROLLBACK")
                blocker.close()
                api.stop()
                loop.call_soon_threadsafe(loop.stop)
                thread.join(timeout=3)
                store.close()

    def test_discover_and_refresh_mid_pagination_disconnect_not_blocked_by_sqlite_write_lock(self) -> None:
        import asyncio
        import sqlite3
        import threading
        import time
        from types import SimpleNamespace
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "archive.db"
            store = ArchiveStore(db_path)
            store.initialize()
            blocker = sqlite3.connect(str(db_path), isolation_level=None, check_same_thread=False)

            def lock_db() -> None:
                blocker.execute("BEGIN IMMEDIATE")

            def unlock_db() -> None:
                if blocker.in_transaction:
                    blocker.execute("ROLLBACK")

            class MidPageDisconnectClient:
                async def connect(self) -> None:
                    return None

                async def disconnect(self) -> None:
                    return None

                async def is_user_authorized(self) -> bool:
                    return True

                async def iter_dialogs(self):
                    yield SimpleNamespace(
                        id=-1001,
                        title="Group 1",
                        is_user=False,
                        is_group=True,
                        is_channel=False,
                        date=None,
                        entity=SimpleNamespace(megagroup=True, broadcast=False, forum=False, username="g1"),
                    )
                    lock_db()
                    raise ConnectionError("dialog page 2 disconnect")

                async def iter_participants(self, origin_id: int, limit: int = 500):
                    yield SimpleNamespace(id=42, username="alice", first_name="Alice", last_name=None, bot=False)
                    lock_db()
                    raise ConnectionError("participant page 2 disconnect")

            account = TelegramAccountConfig(
                account_id="main",
                api_id=1,
                api_hash="hash",
                session_name="main",
                session_dir=root / "sessions",
            )
            config = AppConfig(
                storage=StorageConfig(data_dir=root, database=db_path),
                telegram=TelegramConfig(accounts=[account]),
                server=ServerConfig(token="secret"),
                logging=LoggingConfig(file=None),
            )
            runtime = TelegramRuntimeManager(
                config,
                store,
                client_factory=lambda _cfg: MidPageDisconnectClient(),
                ingest=False,
                connect_wait_seconds=0.5,
                management_timeout_seconds=1.0,
            )
            loop = asyncio.new_event_loop()
            started = threading.Event()

            def run_loop() -> None:
                asyncio.set_event_loop(loop)
                loop.run_until_complete(runtime.start())
                started.set()
                loop.run_forever()
                loop.run_until_complete(runtime.stop())
                loop.close()

            thread = threading.Thread(target=run_loop, daemon=True)
            thread.start()
            started.wait(2)
            for _ in range(50):
                if runtime.statuses() and runtime.statuses()[0]["connected"]:
                    break
                time.sleep(0.01)

            api = SyncApiServer(store, "127.0.0.1", 0, token="secret", config=config, telegram_runtime=runtime)
            api.start_background()
            try:
                assert api._httpd is not None
                port = api._httpd.server_address[1]

                req1 = Request(
                    f"http://127.0.0.1:{port}/manage/discover-origins",
                    data=json.dumps({"account_id": "main", "include_topics": False}).encode("utf-8"),
                    method="POST",
                )
                req1.add_header("Authorization", "Bearer secret")
                req1.add_header("Content-Type", "application/json")
                t0 = time.monotonic()
                with urlopen(req1, timeout=2) as resp1:
                    elapsed1 = time.monotonic() - t0
                    body1 = json.loads(resp1.read().decode("utf-8"))
                unlock_db()
                self.assertEqual(body1["item"]["status"], "partial")
                self.assertEqual(body1["item"]["origins"], 1)
                self.assertEqual(body1["item"]["errors"][0]["code"], "dialog_discovery_failed")
                self.assertLess(elapsed1, 0.25)

                req2 = Request(
                    f"http://127.0.0.1:{port}/manage/participants/refresh",
                    data=json.dumps({"account_id": "main", "origin_id": -1001}).encode("utf-8"),
                    method="POST",
                )
                req2.add_header("Authorization", "Bearer secret")
                req2.add_header("Content-Type", "application/json")
                t1 = time.monotonic()
                with urlopen(req2, timeout=2) as resp2:
                    elapsed2 = time.monotonic() - t1
                    body2 = json.loads(resp2.read().decode("utf-8"))
                unlock_db()
                self.assertEqual(body2["item"]["status"], "partial")
                self.assertEqual(body2["item"]["participants"], 1)
                self.assertEqual(body2["item"]["errors"][0]["code"], "participant_refresh_failed")
                self.assertLess(elapsed2, 0.25)
            finally:
                unlock_db()
                blocker.close()
                api.stop()
                loop.call_soon_threadsafe(loop.stop)
                thread.join(timeout=3)
                store.close()

    def test_patch_account_auth_advances_seq_and_blocks_stale_supervisor_probe(self) -> None:
        import asyncio
        import threading
        import time
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "archive.db"
            store = ArchiveStore(db_path)
            store.initialize()
            probe_entered = threading.Event()
            release_probe = threading.Event()

            class BlockingProbeClient:
                async def connect(self) -> None:
                    return None

                async def disconnect(self) -> None:
                    return None

                async def is_user_authorized(self) -> bool:
                    probe_entered.set()
                    while not release_probe.is_set():
                        await asyncio.sleep(0.01)
                    return False

            account = TelegramAccountConfig(
                account_id="main",
                api_id=1,
                api_hash="hash",
                session_name="main",
                session_dir=root / "sessions",
            )
            config = AppConfig(
                storage=StorageConfig(data_dir=root, database=db_path),
                telegram=TelegramConfig(accounts=[account]),
                server=ServerConfig(token="secret"),
                logging=LoggingConfig(file=None),
            )
            runtime = TelegramRuntimeManager(
                config,
                store,
                client_factory=lambda _cfg: BlockingProbeClient(),
                ingest=False,
                connect_wait_seconds=0.5,
                management_timeout_seconds=2.0,
            )
            loop = asyncio.new_event_loop()
            started = threading.Event()

            def run_loop() -> None:
                asyncio.set_event_loop(loop)
                loop.run_until_complete(runtime.start())
                started.set()
                loop.run_forever()
                loop.run_until_complete(runtime.stop())
                loop.close()

            thread = threading.Thread(target=run_loop, daemon=True)
            thread.start()
            started.wait(2)
            self.assertTrue(probe_entered.wait(2))
            api = SyncApiServer(store, "127.0.0.1", 0, token="secret", config=config, telegram_runtime=runtime)
            api.start_background()
            try:
                assert api._httpd is not None
                port = api._httpd.server_address[1]
                req = Request(
                    f"http://127.0.0.1:{port}/manage/accounts/auth",
                    data=json.dumps({"account_id": "main", "auth_state": "authorized"}).encode("utf-8"),
                    method="PATCH",
                )
                req.add_header("Authorization", "Bearer secret")
                req.add_header("Content-Type", "application/json")
                with urlopen(req, timeout=2) as resp:
                    self.assertEqual(resp.status, 200)
                    body = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(body["item"]["auth_state"], "authorized")

                release_probe.set()
                time.sleep(0.08)
                accounts = {item["account_id"]: item for item in store.list_management_accounts()}
                self.assertEqual(accounts["main"]["auth_state"], "authorized")
            finally:
                release_probe.set()
                api.stop()
                loop.call_soon_threadsafe(loop.stop)
                thread.join(timeout=3)
                store.close()

    def test_discover_and_refresh_prelocked_sqlite_returns_within_budget(self) -> None:
        import asyncio
        import sqlite3
        import threading
        import time
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "archive.db"
            store = ArchiveStore(db_path)
            store.initialize()
            iter_calls = {"dialogs": 0, "participants": 0}

            class CachedAuthDisconnectedClient:
                async def connect(self) -> None:
                    return None

                async def disconnect(self) -> None:
                    return None

                async def is_user_authorized(self) -> bool:
                    return True

                async def iter_dialogs(self):
                    iter_calls["dialogs"] += 1
                    raise ConnectionError("network lost before first dialog page")
                    yield  # pragma: no cover

                async def iter_participants(self, origin_id: int, limit: int = 500):
                    iter_calls["participants"] += 1
                    raise ConnectionError("network lost before first participant page")
                    yield  # pragma: no cover

            account = TelegramAccountConfig(
                account_id="main",
                api_id=1,
                api_hash="hash",
                session_name="main",
                session_dir=root / "sessions",
            )
            config = AppConfig(
                storage=StorageConfig(data_dir=root, database=db_path),
                telegram=TelegramConfig(accounts=[account]),
                server=ServerConfig(token="secret"),
                logging=LoggingConfig(file=None),
            )
            runtime = TelegramRuntimeManager(
                config,
                store,
                client_factory=lambda _cfg: CachedAuthDisconnectedClient(),
                ingest=False,
                connect_wait_seconds=0.5,
                management_timeout_seconds=0.2,
            )
            loop = asyncio.new_event_loop()
            started = threading.Event()

            def run_loop() -> None:
                asyncio.set_event_loop(loop)
                loop.run_until_complete(runtime.start())
                started.set()
                loop.run_forever()
                loop.run_until_complete(runtime.stop())
                loop.close()

            thread = threading.Thread(target=run_loop, daemon=True)
            thread.start()
            started.wait(2)
            for _ in range(50):
                if runtime.statuses() and runtime.statuses()[0]["connected"]:
                    break
                time.sleep(0.01)

            # Lock SQLite BEFORE either HTTP request arrives.
            blocker = sqlite3.connect(str(db_path), isolation_level=None, check_same_thread=False)
            blocker.execute("BEGIN IMMEDIATE")
            api = SyncApiServer(store, "127.0.0.1", 0, token="secret", config=config, telegram_runtime=runtime)
            api.start_background()
            try:
                assert api._httpd is not None
                port = api._httpd.server_address[1]

                req1 = Request(
                    f"http://127.0.0.1:{port}/manage/discover-origins",
                    data=json.dumps({"account_id": "main", "include_topics": False}).encode("utf-8"),
                    method="POST",
                )
                req1.add_header("Authorization", "Bearer secret")
                req1.add_header("Content-Type", "application/json")
                t0 = time.monotonic()
                with urlopen(req1, timeout=2) as resp1:
                    elapsed1 = time.monotonic() - t0
                    body1 = json.loads(resp1.read().decode("utf-8"))
                self.assertEqual(body1["item"]["status"], "failed")
                self.assertEqual(body1["item"]["errors"][0]["code"], "dialog_discovery_failed")
                self.assertEqual(iter_calls["dialogs"], 1)
                self.assertLess(elapsed1, 0.2)

                req2 = Request(
                    f"http://127.0.0.1:{port}/manage/participants/refresh",
                    data=json.dumps({"account_id": "main", "origin_id": -1001}).encode("utf-8"),
                    method="POST",
                )
                req2.add_header("Authorization", "Bearer secret")
                req2.add_header("Content-Type", "application/json")
                t1 = time.monotonic()
                with urlopen(req2, timeout=2) as resp2:
                    elapsed2 = time.monotonic() - t1
                    body2 = json.loads(resp2.read().decode("utf-8"))
                self.assertEqual(body2["item"]["status"], "failed")
                self.assertEqual(body2["item"]["errors"][0]["code"], "participant_refresh_failed")
                self.assertEqual(iter_calls["participants"], 1)
                self.assertLess(elapsed2, 0.2)
            finally:
                blocker.execute("ROLLBACK")
                blocker.close()
                api.stop()
                loop.call_soon_threadsafe(loop.stop)
                thread.join(timeout=3)
                store.close()

    def test_management_writes_off_event_loop_respect_budget_and_committed_counts(self) -> None:
        import asyncio
        import sqlite3
        import threading
        import time
        from types import SimpleNamespace
        from tele_mess_core.telegram.manager import TelegramRuntimeManager

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "archive.db"
            store = ArchiveStore(db_path)
            store.initialize()

            class FirstPageThenDisconnectClient:
                async def connect(self) -> None:
                    return None

                async def disconnect(self) -> None:
                    return None

                async def is_user_authorized(self) -> bool:
                    return True

                async def iter_dialogs(self):
                    yield SimpleNamespace(
                        id=-1001,
                        title="Group 1",
                        is_user=False,
                        is_group=True,
                        is_channel=False,
                        date=None,
                        entity=SimpleNamespace(megagroup=True, broadcast=False, forum=False, username="g1"),
                    )
                    raise ConnectionError("page 2 disconnect")

                async def iter_participants(self, origin_id: int, limit: int = 500):
                    yield SimpleNamespace(id=42, username="alice", first_name="Alice", last_name=None, bot=False)
                    raise ConnectionError("page 2 disconnect")

            account = TelegramAccountConfig(
                account_id="main",
                api_id=1,
                api_hash="hash",
                session_name="main",
                session_dir=root / "sessions",
            )
            config = AppConfig(
                storage=StorageConfig(data_dir=root, database=db_path),
                telegram=TelegramConfig(accounts=[account]),
                server=ServerConfig(token="secret"),
                logging=LoggingConfig(file=None),
            )
            runtime = TelegramRuntimeManager(
                config,
                store,
                client_factory=lambda _cfg: FirstPageThenDisconnectClient(),
                ingest=False,
                connect_wait_seconds=0.5,
                management_timeout_seconds=0.06,
            )
            loop = asyncio.new_event_loop()
            started = threading.Event()

            def run_loop() -> None:
                asyncio.set_event_loop(loop)
                loop.run_until_complete(runtime.start())
                started.set()
                loop.run_forever()
                loop.run_until_complete(runtime.stop())
                loop.close()

            thread = threading.Thread(target=run_loop, daemon=True)
            thread.start()
            started.wait(2)
            for _ in range(50):
                if runtime.statuses() and runtime.statuses()[0]["connected"]:
                    break
                time.sleep(0.01)

            blocker = sqlite3.connect(str(db_path), isolation_level=None, check_same_thread=False)
            blocker.execute("BEGIN IMMEDIATE")
            api = SyncApiServer(store, "127.0.0.1", 0, token="secret", config=config, telegram_runtime=runtime)
            api.start_background()
            try:
                assert api._httpd is not None
                port = api._httpd.server_address[1]

                # 1) All three management operations hit a locked SQLite write after receiving cached/first-page data;
                #    all must stay within the 60ms management budget (well under the 200ms SQLite busy_timeout) and
                #    never count uncommitted rows.
                for path, payload, count_key in (
                    ("/manage/accounts/auth/status", {"account_id": "main"}, None),
                    ("/manage/discover-origins", {"account_id": "main", "include_topics": False}, "origins"),
                    ("/manage/participants/refresh", {"account_id": "main", "origin_id": -1001}, "participants"),
                ):
                    for _ in range(50):
                        if runtime.statuses() and runtime.statuses()[0]["connected"]:
                            break
                        time.sleep(0.01)
                    req = Request(
                        f"http://127.0.0.1:{port}{path}",
                        data=json.dumps(payload).encode("utf-8"),
                        method="POST",
                    )
                    req.add_header("Authorization", "Bearer secret")
                    req.add_header("Content-Type", "application/json")
                    t0 = time.monotonic()
                    with urlopen(req, timeout=2) as resp:
                        elapsed = time.monotonic() - t0
                        body = json.loads(resp.read().decode("utf-8"))
                    self.assertLess(elapsed, 0.18, f"{path} exceeded budget: {elapsed:.3f}s")
                    if count_key is not None:
                        self.assertEqual(body["item"][count_key], 0)
                        self.assertEqual(body["item"]["status"], "failed")
                    else:
                        self.assertEqual(body["item"]["error"]["code"], "auth_status_failed")

                # 2) With a larger budget (>200ms busy_timeout), first-item DB lock fails cleanly without incrementing
                #    committed counts, and the subsequent page-2 disconnect is also captured.
                runtime._runtimes["main"]._management_timeout_seconds = 1.0
                for _ in range(50):
                    if runtime.statuses() and runtime.statuses()[0]["connected"]:
                        break
                    time.sleep(0.01)
                req_disc = Request(
                    f"http://127.0.0.1:{port}/manage/discover-origins",
                    data=json.dumps({"account_id": "main", "include_topics": False}).encode("utf-8"),
                    method="POST",
                )
                req_disc.add_header("Authorization", "Bearer secret")
                req_disc.add_header("Content-Type", "application/json")
                with urlopen(req_disc, timeout=2) as resp_disc:
                    disc_body = json.loads(resp_disc.read().decode("utf-8"))
                self.assertEqual(disc_body["item"]["origins"], 0)
                self.assertEqual(disc_body["item"]["status"], "failed")
                codes = [err["code"] for err in disc_body["item"]["errors"]]
                self.assertIn("origin_discovery_failed", codes)
                self.assertIn("dialog_discovery_failed", codes)
            finally:
                blocker.execute("ROLLBACK")
                blocker.close()
                api.stop()
                loop.call_soon_threadsafe(loop.stop)
                thread.join(timeout=3)
                store.close()
