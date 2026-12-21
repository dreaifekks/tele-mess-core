from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone as dt_timezone
import functools
from importlib import resources
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import threading
import time
from typing import Any, Callable, Iterable
import uuid

try:
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]

from tele_mess_core.media import (
    classify_media_type,
    media_file_extension,
    media_filename,
    media_filename_contains,
    normalize_file_extension_filter,
    normalize_media_type_filter,
)
from tele_mess_core.models import (
    AccountAuthRecord,
    AccountRecord,
    BackupPolicyRecord,
    CaptureCursorRecord,
    ChatRecord,
    DEFAULT_TIMEZONE,
    DailyMessagePointRecord,
    DailyPackageRunRecord,
    DailyPackageScheduleRecord,
    DailySummaryDeliveryRecord,
    DailySummaryJobRecord,
    DailySummaryRecord,
    DailySummaryRunRecord,
    MediaFileRecord,
    MessageRecord,
    OperationEventRecord,
    OriginRecord,
    ParticipantRecord,
    SOURCE_TELEGRAM,
    UserRecord,
    utc_now_iso,
)
from tele_mess_core.archive.migrations import (
    LAST_EVENT_SEQ_META,
    V23_DEFAULT_BATCH_SIZE,
    apply_migrations,
    ensure_legacy_pre_v22_schema,
    migrate_legacy_v1_to_v2,
    migrate_v23_phased,
)

SCHEMA_VERSION = 23
UPGRADE_PENDING_META = "upgrade_pending"
LEGACY_SCHEMA_BASELINE = 12


class ArchiveBaseMixin:
    """SQLite connection lifecycle, advisory/exclusive maintenance locking, and schema initialization."""

    def __init__(
        self,
        database_path: str | Path,
        *,
        _hold_shared_lock: bool = True,
        create_if_missing: bool = True,
        read_only: bool = False,
    ):
        self.database_path = Path(database_path)
        self._is_memory = str(database_path) == ":memory:"
        self._create_if_missing = bool(create_if_missing) and not bool(read_only)
        self._read_only = bool(read_only)
        if not self._is_memory:
            resolved_db = self.database_path.expanduser()
            if not self._create_if_missing:
                if not resolved_db.is_file() or resolved_db.stat().st_size == 0:
                    raise FileNotFoundError(f"Archive database does not exist or is empty: {resolved_db}")
            else:
                self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self._local = threading.local()
        self._state_lock = threading.RLock()
        self._connections: set[sqlite3.Connection] = set()
        self._pkg_media_refs_cache: dict[Path, tuple[int, int, frozenset[str]]] = {}
        self._pkg_dir_walk_cache: dict[Path, tuple[dict[Path, int], frozenset[Path]]] = {}
        self._closed = False
        self._shared_lock_fd: int | None = None
        if _hold_shared_lock and not self._read_only and not self._is_memory and fcntl is not None:
            self.database_path.parent.mkdir(parents=True, exist_ok=True)
            lock_path = self._maintenance_lock_path(self.database_path)
            fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
            try:
                fcntl.flock(fd, fcntl.LOCK_SH)
            except Exception:
                os.close(fd)
                raise
            self._shared_lock_fd = fd
        self._conn

    @staticmethod
    def _maintenance_lock_path(database_path: Path) -> Path:
        resolved = database_path.expanduser().resolve()
        return resolved.parent / f".{resolved.name}.maintenance.lock"

    @classmethod
    @contextmanager
    def acquire_exclusive_maintenance_lock(cls, database_path: str | Path):
        db_path = Path(database_path).expanduser().resolve()
        db_path.parent.mkdir(parents=True, exist_ok=True)
        if fcntl is None:  # pragma: no cover
            yield
            return
        lock_path = cls._maintenance_lock_path(db_path)
        fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise RuntimeError(
                    f"Cannot replace active database while another connection is open: {db_path}"
                ) from exc
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def enter_exclusive_maintenance_mode(self) -> None:
        """Acquire and hold SQLite EXCLUSIVE locking mode on the current connection."""
        with self._lock:
            conn = self._conn
            if conn.in_transaction:
                conn.commit()
            conn.execute("PRAGMA busy_timeout = 1500")
            conn.execute("PRAGMA locking_mode = EXCLUSIVE")
            try:
                conn.execute("BEGIN EXCLUSIVE")
                conn.commit()
            except sqlite3.OperationalError as exc:
                conn.execute("PRAGMA locking_mode = NORMAL")
                conn.execute("PRAGMA busy_timeout = 30000")
                raise RuntimeError(
                    f"Cannot replace active database while another connection is open: {self.database_path}"
                ) from exc

    def prepare_for_exclusive_replacement(self) -> None:
        """Retire -wal/-shm via DELETE mode, then hold EXCLUSIVE lock with in-memory journal across os.replace."""
        with self._lock:
            conn = self._conn
            if conn.in_transaction:
                conn.commit()
            try:
                mode_row = conn.execute("PRAGMA journal_mode = DELETE").fetchone()
            except sqlite3.OperationalError as exc:
                raise RuntimeError(
                    f"Cannot retire WAL before replacing database while another connection is open: {self.database_path}"
                ) from exc
            if mode_row is None or str(mode_row[0]).lower() != "delete":
                raise RuntimeError(f"Unexpected journal_mode before database replacement: {mode_row[0] if mode_row else None}")
            mem_row = conn.execute("PRAGMA journal_mode = MEMORY").fetchone()
            if mem_row is None or str(mem_row[0]).lower() != "memory":
                raise RuntimeError(
                    f"Unexpected in-memory journal_mode before database replacement: {mem_row[0] if mem_row else None}"
                )
            conn.execute("PRAGMA locking_mode = EXCLUSIVE")
            conn.execute("BEGIN EXCLUSIVE")

    @property
    def _lock(self) -> threading.RLock:
        lock = getattr(self._local, "lock", None)
        if lock is None:
            lock = threading.RLock()
            self._local.lock = lock
        return lock

    def _open_connection(self, *, timeout: float = 30.0, busy_timeout_ms: int = 30000) -> sqlite3.Connection:
        if not self._is_memory and (self._read_only or not self._create_if_missing):
            mode = "ro" if self._read_only else "rw"
            uri = f"{self.database_path.expanduser().resolve().as_uri()}?mode={mode}"
            connection = sqlite3.connect(uri, uri=True, check_same_thread=False, timeout=timeout)
        else:
            connection = sqlite3.connect(str(self.database_path), check_same_thread=False, timeout=timeout)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)}")
        if self._read_only:
            connection.execute("PRAGMA query_only = ON")
        else:
            connection.execute("PRAGMA synchronous = NORMAL")
        connection.create_function("tmc_media_filename", 1, media_filename, deterministic=True)
        connection.create_function("tmc_media_file_extension", 1, media_file_extension, deterministic=True)
        connection.create_function("tmc_media_type", 3, classify_media_type, deterministic=True)
        connection.create_function("tmc_media_filename_contains", 2, media_filename_contains, deterministic=True)
        return connection

    @property
    def _conn(self) -> sqlite3.Connection:
        if self._closed:
            raise RuntimeError("ArchiveStore is closed")
        connection = getattr(self._local, "connection", None)
        if connection is not None:
            return connection
        connection = self._open_connection()
        self._local.connection = connection
        with self._state_lock:
            if self._closed:
                connection.close()
                raise RuntimeError("ArchiveStore is closed")
            self._connections.add(connection)
        return connection

    def close(self) -> None:
        with self._state_lock:
            if self._closed:
                return
            self._closed = True
            connections = list(self._connections)
            self._connections.clear()
            lock_fd = self._shared_lock_fd
            self._shared_lock_fd = None
        try:
            for connection in connections:
                connection.close()
        finally:
            if lock_fd is not None:
                try:
                    if fcntl is not None:
                        fcntl.flock(lock_fd, fcntl.LOCK_UN)
                finally:
                    os.close(lock_fd)

    def close_thread_connection(self) -> None:
        connection = getattr(self._local, "connection", None)
        if connection is None:
            return
        try:
            if connection.in_transaction:
                connection.rollback()
        finally:
            connection.close()
            del self._local.connection
            with self._state_lock:
                self._connections.discard(connection)

    def validate_compatible_without_upgrade(self, *, min_version: int = 22, read_only: bool = False) -> int:
        """Verify an existing archive is at least `min_version` without running schema migrations."""
        with self._lock:
            existing = self._validate_existing_schema_version()
            if existing < min_version:
                raise RuntimeError(
                    f"Database schema version {existing} is older than required version {min_version}; "
                    "run upgrade-db or initialize without --no-upgrade first."
                )
            if self.get_meta(UPGRADE_PENDING_META) is not None:
                raise RuntimeError("Database has an unfinished schema upgrade (upgrade_pending=1)")
            if not read_only:
                self._conn.execute("PRAGMA journal_mode = WAL")
            else:
                self._conn.execute("PRAGMA query_only = ON")
            return existing

    def initialize(
        self,
        *,
        raw_json_cutoff_sent_at: str | None = None,
        clear_plain_text_raw_json: bool = False,
        migration_batch_size: int = V23_DEFAULT_BATCH_SIZE,
    ) -> None:
        """Create or upgrade the archive schema; a current database is left untouched."""
        with self._lock:
            existing_schema_version = self._validate_existing_schema_version()
            self._conn.execute("PRAGMA journal_mode = WAL")
            want_extra_cleanup = clear_plain_text_raw_json or (raw_json_cutoff_sent_at is not None)
            if (
                existing_schema_version == self._target_schema_version()
                and self.get_meta(UPGRADE_PENDING_META) is None
                and self._has_schema_objects()
                and not want_extra_cleanup
            ):
                # An open of an earlier release interrupted after its last
                # migration can leave the archive without its ID.
                changed = False
                if self.get_meta("database_id") is None:
                    self.set_meta("database_id", str(uuid.uuid4()))
                    changed = True
                if self.get_meta(LAST_EVENT_SEQ_META) is None:
                    max_row = self._conn.execute(
                        "SELECT COALESCE(MAX(event_seq), 0) FROM messages WHERE event_seq > 0"
                    ).fetchone()
                    self.set_meta(LAST_EVENT_SEQ_META, str(int(max_row[0]) if max_row else 0))
                    changed = True
                if changed:
                    self._conn.commit()
                return
            is_empty = self._conn.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is None
            if is_empty:
                try:
                    self._conn.executescript(_schema_sql())
                    if self.get_meta("database_id") is None:
                        self.set_meta("database_id", str(uuid.uuid4()))
                    if self.get_meta(LAST_EVENT_SEQ_META) is None:
                        self.set_meta(LAST_EVENT_SEQ_META, "0")
                    self.set_meta("schema_version", str(self._target_schema_version()))
                    self._conn.execute("DELETE FROM meta WHERE key = ?", (UPGRADE_PENDING_META,))
                    self._conn.execute(f"PRAGMA user_version = {self._target_schema_version()}")
                    self._conn.commit()
                except Exception:
                    self._conn.rollback()
                    raise
                return

            if str(self.database_path) != ":memory:":
                self._initialize_exclusive_upgrade(
                    existing_schema_version,
                    raw_json_cutoff_sent_at=raw_json_cutoff_sent_at,
                    clear_plain_text_raw_json=clear_plain_text_raw_json,
                    migration_batch_size=migration_batch_size,
                )
                return

            with self._without_secure_delete_unlocked():
                try:
                    self._upgrade_schema(
                        existing_schema_version,
                        commit_batches=False,
                        raw_json_cutoff_sent_at=raw_json_cutoff_sent_at,
                        clear_plain_text_raw_json=clear_plain_text_raw_json,
                        migration_batch_size=migration_batch_size,
                    )
                    if self.get_meta("database_id") is None:
                        self.set_meta("database_id", str(uuid.uuid4()))
                    self.set_meta("schema_version", str(self._target_schema_version()))
                    self._conn.execute("DELETE FROM meta WHERE key = ?", (UPGRADE_PENDING_META,))
                    self._conn.execute(f"PRAGMA user_version = {self._target_schema_version()}")
                    self._conn.commit()
                except Exception:
                    if self._conn.in_transaction:
                        self._conn.rollback()
                    raise

    def _initialize_exclusive_upgrade(
        self,
        existing_schema_version: int,
        *,
        raw_json_cutoff_sent_at: str | None = None,
        clear_plain_text_raw_json: bool = False,
        migration_batch_size: int = V23_DEFAULT_BATCH_SIZE,
    ) -> None:
        """Hold an exclusive SQLite lock across a schema upgrade so active older services are never broken."""
        conn = self._conn
        conn.execute("PRAGMA busy_timeout = 1500")
        conn.execute("PRAGMA locking_mode = EXCLUSIVE")
        try:
            conn.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            conn.execute("PRAGMA locking_mode = NORMAL")
            conn.execute("PRAGMA busy_timeout = 30000")
            raise RuntimeError(
                f"Cannot upgrade archive schema from v{existing_schema_version} to v{self._target_schema_version()} "
                "while another process has the database open; stop running services before upgrading."
            ) from exc
        try:
            self._upgrade_schema(
                existing_schema_version,
                commit_batches=True,
                raw_json_cutoff_sent_at=raw_json_cutoff_sent_at,
                clear_plain_text_raw_json=clear_plain_text_raw_json,
                migration_batch_size=migration_batch_size,
            )
            if self.get_meta("database_id") is None:
                self.set_meta("database_id", str(uuid.uuid4()))
            self.set_meta("schema_version", str(self._target_schema_version()))
            conn.execute("DELETE FROM meta WHERE key = ?", (UPGRADE_PENDING_META,))
            conn.execute(f"PRAGMA user_version = {self._target_schema_version()}")
            conn.commit()
        except Exception:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            self.close_thread_connection()

    def _upgrade_schema(
        self,
        existing_schema_version: int,
        *,
        commit_batches: bool = True,
        raw_json_cutoff_sent_at: str | None = None,
        clear_plain_text_raw_json: bool = False,
        migration_batch_size: int = V23_DEFAULT_BATCH_SIZE,
    ) -> None:
        tables_sql, object_statements = _schema_sql_parts()
        message_fts_existed = self._has_table("message_fts")
        if self._has_table("messages") and not self._has_column("messages", "account_id"):
            self._migrate_v1_to_v2()
        else:
            self._conn.executescript(tables_sql)
        # Migrations commit one by one; the marker keeps the fast path closed
        # until the triggers and the full-text index are rebuilt as well.
        self.set_meta(UPGRADE_PENDING_META, "1")
        self._conn.commit()
        self._ensure_current_schema()
        current_version = self.get_meta("schema_version")
        effective_version = max(
            int(current_version) if current_version else existing_schema_version,
            LEGACY_SCHEMA_BASELINE,
        )
        if effective_version < 22:
            if self._conn.in_transaction:
                self._conn.commit()
            apply_migrations(self._conn, effective_version, 22)
            effective_version = 22
        migrate_v23_phased(
            self._conn,
            commit_batches=commit_batches,
            batch_size=migration_batch_size,
            raw_json_cutoff_sent_at=raw_json_cutoff_sent_at,
            clear_plain_text_raw_json=clear_plain_text_raw_json,
        )
        effective_version = max(effective_version, 23)
        if effective_version < self._target_schema_version():
            if self._conn.in_transaction:
                self._conn.commit()
            apply_migrations(self._conn, effective_version, self._target_schema_version())
        # Replacing the triggers and checking the index share one write
        # transaction with the final version stamp in initialize(), so no
        # message can be written while the full-text triggers are missing.
        if not self._conn.in_transaction:
            self._conn.execute("BEGIN IMMEDIATE")
        self._conn.execute("DROP INDEX IF EXISTS idx_messages_deleted")
        for trigger in ("messages_ai", "messages_ad", "messages_au"):
            self._conn.execute(f"DROP TRIGGER IF EXISTS {trigger}")
        for statement in object_statements:
            self._conn.execute(statement)
        if not message_fts_existed or not self._message_fts_integrity_is_valid():
            self._rebuild_message_fts()

    def _has_schema_objects(self) -> bool:
        """Whether every table, index, and trigger of the snapshot exists; an older
        release recreated them on each open, so an interrupted open can leave one missing."""
        existing = {str(row[0]) for row in self._conn.execute("SELECT name FROM sqlite_master")}
        if "events" in existing or "idx_messages_deleted" in existing:
            return False
        if not (
            _schema_object_names() <= existing
            and self._has_column("messages", "event_seq")
            and self._has_column("messages", "last_event_type")
            and self._has_column("messages", "last_event_at")
            and self._has_column("messages", "is_imported")
            and self._has_column("delivery_outbox", "claim_token")
            and self._has_column("delivery_outbox", "send_random_id")
            and self._has_column("media_download_jobs", "replace_existing")
            and self._has_column("media_download_jobs", "target_edited_at")
            and self._has_column("media_download_jobs", "pending_file_path")
        ):
            return False
        missing_random = self._conn.execute(
            "SELECT 1 FROM delivery_outbox WHERE send_random_id IS NULL LIMIT 1"
        ).fetchone()
        return missing_random is None

    def _rebuild_message_fts(self) -> None:
        self._conn.execute("INSERT INTO message_fts(message_fts) VALUES('rebuild')")

    def _validate_existing_schema_version(self) -> int:
        user_version = int(self._conn.execute("PRAGMA user_version").fetchone()[0])
        meta_version = 0
        if self._has_table("meta"):
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key = 'schema_version'"
            ).fetchone()
            if row is not None:
                try:
                    meta_version = int(row["value"])
                except (TypeError, ValueError) as exc:
                    raise RuntimeError("Database schema_version metadata is invalid") from exc
        newest = max(user_version, meta_version)
        if newest > self._target_schema_version():
            raise RuntimeError(
                f"Database schema version {newest} is newer than supported version {self._target_schema_version()}"
            )
        if user_version and meta_version and user_version != meta_version:
            raise RuntimeError(
                "Database schema version metadata is inconsistent: "
                f"meta={meta_version}, user_version={user_version}"
            )
        return newest

    def _message_fts_integrity_is_valid(self) -> bool:
        try:
            self._conn.execute(
                "INSERT INTO message_fts(message_fts, rank) VALUES('integrity-check', 1)"
            )
        except sqlite3.DatabaseError:
            return False
        return True

    def get_meta(self, key: str) -> str | None:
        row = self._conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row["value"] if row else None

    def set_meta(self, key: str, value: str) -> None:
        self._conn.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )

    def _has_table(self, name: str) -> bool:
        row = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
            (name,),
        ).fetchone()
        return row is not None

    def _has_column(self, table: str, column: str) -> bool:
        if not self._has_table(table):
            return False
        rows = self._conn.execute(f"PRAGMA table_info({table})").fetchall()
        return any(row["name"] == column for row in rows)

    def _ensure_column(self, table: str, column: str, definition: str) -> None:
        if self._has_table(table) and not self._has_column(table, column):
            self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")

    @staticmethod
    def _target_schema_version() -> int:
        from tele_mess_core.archive import store as _store_mod

        return int(_store_mod.SCHEMA_VERSION)

    def _ensure_current_schema(self) -> None:
        ensure_legacy_pre_v22_schema(self._conn)

    def _migrate_v1_to_v2(self) -> None:
        migrate_legacy_v1_to_v2(self._conn, _schema_sql())


def _schema_sql() -> str:
    return resources.files("tele_mess_core.archive").joinpath("schema.sql").read_text()


@functools.cache
def _schema_object_names() -> frozenset[str]:
    return frozenset(
        re.findall(
            r"CREATE\s+(?:UNIQUE\s+)?(?:VIRTUAL\s+)?(?:TABLE|INDEX|TRIGGER)\s+(?:IF\s+NOT\s+EXISTS\s+)?(\w+)",
            _schema_sql(),
            flags=re.IGNORECASE,
        )
    )


def _schema_sql_parts() -> tuple[str, list[str]]:
    """Split the schema snapshot into table statements and the indexes and triggers built on them."""
    tables: list[str] = []
    objects: list[str] = []
    statement = ""
    for line in _schema_sql().splitlines(keepends=True):
        statement += line
        if sqlite3.complete_statement(statement):
            target = tables if re.match(r"\s*CREATE\s+(VIRTUAL\s+)?TABLE\b", statement) else objects
            target.append(statement.strip())
            statement = ""
    return "\n".join(tables), objects


def _row_to_dict(
    row: sqlite3.Row,
    json_fields: set[str] | None = None,
    bool_fields: set[str] | None = None,
) -> dict[str, Any]:
    json_fields = json_fields or set()
    bool_fields = bool_fields or set()
    data = dict(row)
    for key in json_fields:
        value = data.get(key)
        if isinstance(value, str) and value:
            try:
                data[key] = json.loads(value)
            except json.JSONDecodeError:
                pass
    for key in bool_fields:
        if key in data and data[key] is not None:
            data[key] = bool(data[key])
    return data


def _like_pattern(term: str) -> str:
    escaped = term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


def _bounded_limit(limit: int, max_limit: int = 1000) -> int:
    if limit <= 0:
        return 1
    return min(limit, max_limit)
