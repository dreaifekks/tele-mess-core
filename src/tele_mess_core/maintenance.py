from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import sqlite3
import subprocess
import tempfile
import uuid
from typing import TYPE_CHECKING, Any

from tele_mess_core.archive import ArchiveStore
from tele_mess_core.archive.store import _parse_pending_paths, collect_package_json_media_refs
from tele_mess_core.config import app_workspace_dir
from tele_mess_core.models import utc_now_iso

if TYPE_CHECKING:
    from tele_mess_core.config import AppConfig


RAW_JSON_CLEANUP_SYSTEMD_BASENAME = "tele-mess-core-raw-json-cleanup"
RAW_JSON_CLEANUP_BATCH_SIZE = 10_000
DAILY_PACKAGES_DEFAULT_RETENTION_DAYS = 14
OPERATION_EVENTS_DEFAULT_RETENTION_DAYS = 30
_HASH_CHUNK_BYTES = 1024 * 1024


def raw_json_cutoff_for_retention(retention_days: int) -> str:
    if retention_days < 1:
        raise ValueError("retention_days must be at least 1")
    return (datetime.now(timezone.utc) - timedelta(days=retention_days)).isoformat()


def cleanup_message_raw_json(
    store: ArchiveStore,
    *,
    retention_days: int,
    cutoff_sent_at: str | None = None,
    dry_run: bool = False,
    vacuum: bool = False,
    vacuum_into_path: str | Path | None = None,
    clear_plain_text: bool = False,
    clear_user_raw: bool = False,
    prune_ok_operations_days: int | None = None,
    batch_size: int = RAW_JSON_CLEANUP_BATCH_SIZE,
) -> dict[str, Any]:
    if batch_size < 1:
        raise ValueError("batch_size must be at least 1")
    if vacuum and vacuum_into_path is not None:
        raise ValueError("Specify at most one of vacuum or vacuum_into_path")
    if prune_ok_operations_days is not None and prune_ok_operations_days < 1:
        raise ValueError("prune_ok_operations_days must be at least 1")

    cutoff = cutoff_sent_at or raw_json_cutoff_for_retention(retention_days)
    before_total = store.message_raw_json_stats()
    cutoff_eligible = store.message_raw_json_stats(cutoff_sent_at=cutoff)
    plain_text_eligible = (
        store.plain_text_message_raw_json_stats(exclude_before_sent_at=cutoff)
        if clear_plain_text
        else {"message_count": 0, "raw_json_bytes": 0}
    )
    eligible = {
        "message_count": int(cutoff_eligible["message_count"]) + int(plain_text_eligible["message_count"]),
        "raw_json_bytes": int(cutoff_eligible["raw_json_bytes"]) + int(plain_text_eligible["raw_json_bytes"]),
    }
    users_eligible = store.user_raw_json_count() if clear_user_raw else 0
    op_cutoff = (
        raw_json_cutoff_for_retention(prune_ok_operations_days)
        if prune_ok_operations_days is not None
        else None
    )
    prune_ok_operations_eligible = (
        store.ok_operation_events_count_before(op_cutoff)
        if op_cutoff is not None
        else 0
    )
    removed = {"message_count": 0, "raw_json_bytes": 0}
    plain_text_removed = {"message_count": 0, "raw_json_bytes": 0}
    users_cleared = 0
    pruned_ok_operations = 0
    checkpoint = {"busy": 0, "log": 0, "checkpointed": 0}
    vacuumed = False
    vacuum_into_result: dict[str, Any] | None = None

    if not dry_run:
        removed = store.clear_message_raw_json_before(cutoff, batch_size=batch_size)
        if clear_plain_text:
            plain_text_removed = store.clear_plain_text_message_raw_json(batch_size=batch_size)
        if clear_user_raw:
            users_cleared = store.clear_user_raw_json(batch_size=batch_size)
        if op_cutoff is not None:
            pruned_ok_operations = store.prune_ok_operation_events_before(
                op_cutoff,
                batch_size=batch_size,
            )

        did_mutate = bool(
            removed["message_count"]
            or plain_text_removed["message_count"]
            or users_cleared
            or pruned_ok_operations
        )
        if did_mutate or vacuum or vacuum_into_path is not None:
            checkpoint = store.wal_checkpoint_truncate()
        if vacuum_into_path is not None:
            vacuum_into_result = store.vacuum_into(vacuum_into_path)
        elif vacuum:
            store.vacuum()
            vacuumed = True
            checkpoint = store.wal_checkpoint_truncate()

    after_total = store.message_raw_json_stats()
    result: dict[str, Any] = {
        "retention_days": retention_days,
        "cutoff_sent_at": cutoff,
        "batch_size": batch_size,
        "dry_run": dry_run,
        "vacuum": vacuumed,
        "before": before_total,
        "eligible": eligible,
        "removed": removed,
        "checkpoint": checkpoint,
        "after": after_total,
    }
    if clear_plain_text:
        result["cutoff_eligible"] = cutoff_eligible
        result["plain_text_eligible"] = plain_text_eligible
        result["plain_text_removed"] = plain_text_removed
    if clear_user_raw:
        result["users_raw_json_eligible"] = users_eligible
        result["users_raw_json_cleared"] = users_cleared
    if prune_ok_operations_days is not None and op_cutoff is not None:
        result["prune_ok_operations_cutoff"] = op_cutoff
        result["prune_ok_operation_events_eligible"] = prune_ok_operations_eligible
        result["pruned_ok_operation_events"] = pruned_ok_operations
    if vacuum_into_result is not None:
        result["vacuum_into"] = vacuum_into_result
    return result


def cleanup_daily_packages(
    store: ArchiveStore,
    config: "AppConfig",
    *,
    retention_days: int = DAILY_PACKAGES_DEFAULT_RETENTION_DAYS,
    cutoff_finished_at: str | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Prune expired daily-packages intermediate directories while preserving SQLite summaries and points."""
    if retention_days < 1:
        raise ValueError("retention_days must be at least 1")
    from tele_mess_core.daily import can_reconstruct_daily_summary

    cutoff = cutoff_finished_at or raw_json_cutoff_for_retention(retention_days)
    daily_root = (config.daily.output_dir or (config.storage.data_dir / "daily-packages")).expanduser().resolve()
    quarantine_root = daily_root / ".quarantine"

    recovered_quarantine = 0
    if not dry_run and quarantine_root.is_dir():
        for entry in sorted(quarantine_root.iterdir()):
            pkg_id = entry.name.split("--", 1)[0]
            pkg_row = store.get_daily_package_run(pkg_id)
            if pkg_row is None or pkg_row.get("output_dir") is None:
                if entry.is_dir() and not entry.is_symlink():
                    shutil.rmtree(entry, ignore_errors=True)
                    recovered_quarantine += 1

    runs = store.list_all_daily_package_runs_for_cleanup()
    candidates: list[dict[str, Any]] = []
    skipped_active = 0
    skipped_recent = 0
    skipped_unrecoverable = 0
    already_cleaned = 0

    for pkg in runs:
        pkg_id = str(pkg["run_id"])
        status = str(pkg.get("status") or "")
        pkg_root = _resolve_package_run_root(daily_root, pkg)
        has_paths_in_db = any(
            pkg.get(field) for field in ("output_dir", "package_json_path", "package_md_path")
        ) or any(
            s.get("output_dir") or s.get("summary_path") for s in pkg.get("summary_runs") or []
        )
        dir_exists = pkg_root is not None and pkg_root.exists()
        if not has_paths_in_db and not dir_exists:
            already_cleaned += 1
            continue

        if status not in {"completed", "failed", "canceled"}:
            skipped_active += 1
            continue
        summary_runs = pkg.get("summary_runs") or []
        jobs = pkg.get("jobs") or []
        if any(str(s.get("status") or "") not in {"completed", "failed", "canceled"} for s in summary_runs):
            skipped_active += 1
            continue
        if any(str(j.get("status") or "") in {"queued", "running", "cancel_requested"} for j in jobs):
            skipped_active += 1
            continue
        if pkg.get("has_active_outbox"):
            skipped_active += 1
            continue

        timestamps = [str(pkg.get("finished_at") or pkg.get("started_at") or "")]
        for s in summary_runs:
            timestamps.append(str(s.get("finished_at") or s.get("started_at") or ""))
        for j in jobs:
            timestamps.append(str(j.get("finished_at") or j.get("updated_at") or j.get("started_at") or ""))
        if any(not ts for ts in timestamps) or max(timestamps) >= cutoff:
            skipped_recent += 1
            continue

        expect_important = int(pkg.get("important_origin_count") or 0) > 0
        unrecoverable = False
        for s in summary_runs:
            if str(s.get("status") or "") == "completed":
                if not can_reconstruct_daily_summary(
                    store,
                    str(s["run_id"]),
                    expect_important=expect_important,
                ):
                    unrecoverable = True
                    break
        if unrecoverable:
            skipped_unrecoverable += 1
            continue

        logical_bytes, allocated_bytes, file_count = _dir_usage(pkg_root) if dir_exists and pkg_root else (0, 0, 0)
        candidates.append(
            {
                "package_run_id": pkg_id,
                "date": pkg.get("date"),
                "last_activity_at": max(timestamps),
                "pkg_root": pkg_root,
                "dir_exists": dir_exists,
                "file_count": file_count,
                "logical_bytes": logical_bytes,
                "allocated_bytes": allocated_bytes,
            }
        )

    cleaned_runs = 0
    reclaimed_logical_bytes = 0
    reclaimed_allocated_bytes = 0
    removed_files = 0

    if not dry_run and candidates:
        if daily_root.exists():
            quarantine_root.mkdir(parents=True, exist_ok=True)
        for item in candidates:
            pkg_id = str(item["package_run_id"])
            pkg_root = item["pkg_root"]
            quarantine_target = quarantine_root / f"{pkg_id}--{uuid.uuid4().hex[:8]}"

            def _do_move() -> None:
                if pkg_root is not None and pkg_root.exists():
                    quarantine_root.mkdir(parents=True, exist_ok=True)
                    os.replace(pkg_root, quarantine_target)

            def _undo_move() -> None:
                if pkg_root is not None and quarantine_target.exists() and not pkg_root.exists():
                    os.replace(quarantine_target, pkg_root)

            applied = store.finalize_daily_package_cleanup_for_run(
                pkg_id,
                cutoff_iso=cutoff,
                quarantine_move=_do_move,
                rollback_move=_undo_move,
            )
            if not applied:
                skipped_active += 1
                continue
            if quarantine_target.exists():
                shutil.rmtree(quarantine_target)
            if pkg_root is not None:
                date_dir = pkg_root.parent
                if date_dir != daily_root and date_dir.is_dir():
                    try:
                        date_dir.rmdir()
                    except OSError:
                        pass
            cleaned_runs += 1
            reclaimed_logical_bytes += int(item["logical_bytes"])
            reclaimed_allocated_bytes += int(item["allocated_bytes"])
            removed_files += int(item["file_count"])

        if quarantine_root.is_dir():
            try:
                quarantine_root.rmdir()
            except OSError:
                pass

    return {
        "daily_output_dir": str(daily_root),
        "retention_days": retention_days,
        "cutoff_finished_at": cutoff,
        "dry_run": dry_run,
        "total_runs_inspected": len(runs),
        "already_cleaned_runs": already_cleaned,
        "skipped_active_runs": skipped_active,
        "skipped_recent_runs": skipped_recent,
        "skipped_unrecoverable_runs": skipped_unrecoverable,
        "recovered_quarantine_dirs": recovered_quarantine,
        "eligible_runs": len(candidates),
        "eligible_files": sum(int(item["file_count"]) for item in candidates),
        "eligible_logical_bytes": sum(int(item["logical_bytes"]) for item in candidates),
        "eligible_allocated_bytes": sum(int(item["allocated_bytes"]) for item in candidates),
        "cleaned_runs": cleaned_runs,
        "removed_files": removed_files,
        "reclaimed_logical_bytes": reclaimed_logical_bytes,
        "reclaimed_allocated_bytes": reclaimed_allocated_bytes,
        "sample_run_ids": [str(item["package_run_id"]) for item in candidates[:20]],
    }


def cleanup_media_files(
    store: ArchiveStore,
    config: "AppConfig | None" = None,
    *,
    unreferenced_action: str = "report",
    quarantine_dir: str | Path | None = None,
    dedup_hardlinks: bool = False,
    dry_run: bool = True,
    allow_empty_archive: bool = False,
) -> dict[str, Any]:
    """Offline/safe media maintenance using an O(1)-RAM disk-backed SQLite scratch catalog."""
    if unreferenced_action not in {"report", "quarantine", "delete"}:
        raise ValueError("unreferenced_action must be report, quarantine, or delete")
    if str(store.database_path) != ":memory:":
        resolved_db = store.database_path.expanduser().resolve()
        if not resolved_db.is_file() or resolved_db.stat().st_size == 0:
            raise FileNotFoundError(f"Archive database does not exist or is empty: {resolved_db}")
    if not store.is_initialized_archive():
        raise RuntimeError(f"Archive database is not initialized: {store.database_path}")

    base_parent = store.database_path.expanduser().resolve().parent
    media_root = (base_parent / "media").resolve()
    if not media_root.is_dir():
        return {
            "media_dir": str(media_root),
            "dry_run": dry_run,
            "unreferenced_action": unreferenced_action,
            "quarantine_dir": None,
            "dedup_hardlinks": dedup_hardlinks,
            "referenced_active_files": 0,
            "protected_pending_files": 0,
            "protected_package_files": 0,
            "package_ref_errors": [],
            "unreferenced": {
                "count": 0,
                "logical_bytes": 0,
                "allocated_bytes": 0,
                "acted_count": 0,
                "sample_paths": [],
            },
            "dedup": {
                "duplicate_groups": 0,
                "duplicate_files": 0,
                "relinked_files": 0,
                "reclaimable_logical_bytes": 0,
                "reclaimable_allocated_bytes": 0,
            },
        }

    base_parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".tmc-media-maint-", dir=str(base_parent)) as scratch_dir:
        scratch_conn = sqlite3.connect(str(Path(scratch_dir) / "catalog.db"))
        try:
            scratch_conn.execute("PRAGMA journal_mode = OFF")
            scratch_conn.execute("PRAGMA synchronous = OFF")
            scratch_conn.execute("PRAGMA temp_store = FILE")
            scratch_conn.executescript(
                """
                CREATE TABLE protected_paths (
                  path TEXT PRIMARY KEY,
                  source_kind TEXT NOT NULL
                );
                CREATE TABLE protected_inodes (
                  dev INTEGER NOT NULL,
                  ino INTEGER NOT NULL,
                  PRIMARY KEY (dev, ino)
                );
                CREATE TABLE active_files (
                  path TEXT PRIMARY KEY,
                  dev INTEGER NOT NULL,
                  size INTEGER NOT NULL,
                  ino INTEGER NOT NULL,
                  nlink INTEGER NOT NULL,
                  blocks INTEGER NOT NULL
                );
                CREATE INDEX idx_active_dev_size ON active_files(dev, size);
                CREATE TABLE unref_inodes (
                  dev INTEGER NOT NULL,
                  ino INTEGER NOT NULL,
                  alloc_bytes INTEGER NOT NULL,
                  PRIMARY KEY (dev, ino)
                );
                CREATE TABLE unref_candidates (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  path TEXT NOT NULL,
                  dev INTEGER NOT NULL,
                  ino INTEGER NOT NULL,
                  size INTEGER NOT NULL
                );
                CREATE TABLE inode_hashes (
                  dev INTEGER NOT NULL,
                  ino INTEGER NOT NULL,
                  sha256 TEXT NOT NULL,
                  PRIMARY KEY (dev, ino)
                );
                CREATE TABLE dedup_entries (
                  dev INTEGER NOT NULL,
                  size INTEGER NOT NULL,
                  sha256 TEXT NOT NULL,
                  ino INTEGER NOT NULL,
                  nlink INTEGER NOT NULL,
                  blocks INTEGER NOT NULL,
                  path TEXT NOT NULL
                );
                CREATE INDEX idx_dedup_group ON dedup_entries(dev, size, sha256);
                """
            )

            def _protect_resolved_path(resolved: Path, source_kind: str) -> None:
                scratch_conn.execute(
                    "INSERT OR IGNORE INTO protected_paths(path, source_kind) VALUES (?, ?)",
                    (str(resolved), source_kind),
                )
                try:
                    st = resolved.lstat()
                except OSError:
                    return
                scratch_conn.execute(
                    "INSERT OR IGNORE INTO protected_inodes(dev, ino) VALUES (?, ?)",
                    (int(st.st_dev), int(st.st_ino)),
                )

            quarantine_root = (
                Path(quarantine_dir).expanduser().resolve()
                if quarantine_dir is not None
                else (media_root / ".quarantine-unreferenced")
            )
            extra_daily_roots: list[Path] = []
            if config is not None:
                extra_daily_roots.append(
                    (config.daily.output_dir or (config.storage.data_dir / "daily-packages")).expanduser().resolve()
                )

            # 1) Collect retained package.json references FIRST before any pending-path deletion.
            package_ref_errors = _populate_retained_package_media_paths(
                store,
                config,
                on_ref=lambda p: _protect_resolved_path(p, "package"),
            )
            scratch_conn.commit()
            if package_ref_errors and not dry_run and unreferenced_action in {"quarantine", "delete"}:
                raise RuntimeError(
                    "Refusing destructive media cleanup because retained daily package.json files could not be parsed: "
                    + "; ".join(package_ref_errors[:5])
                )

            pre_package_count = int(
                scratch_conn.execute(
                    "SELECT COUNT(*) FROM protected_paths WHERE source_kind = 'package'"
                ).fetchone()[0]
            )
            if (
                not dry_run
                and unreferenced_action in {"quarantine", "delete"}
                and not allow_empty_archive
                and pre_package_count == 0
                and store.total_message_count() == 0
                and next(iter(store.iter_active_media_file_paths(batch_size=1)), None) is None
                and next(iter(store.iter_pending_media_file_paths(batch_size=1)), None) is None
                and _media_root_has_cleanup_targets(media_root, quarantine_root)
            ):
                raise RuntimeError(
                    "Refusing destructive media cleanup against an empty archive "
                    "(0 messages and 0 tracked media references); pass allow_empty_archive=True "
                    "or --allow-empty-archive if intentional."
                )

            def _is_pkg_protected(raw_candidate: str) -> bool:
                if package_ref_errors:
                    return True
                resolved = str(Path(raw_candidate).expanduser().resolve())
                row = scratch_conn.execute(
                    "SELECT 1 FROM protected_paths WHERE path = ? AND source_kind = 'package' LIMIT 1",
                    (resolved,),
                ).fetchone()
                return row is not None

            # 2) Clean orphan pending paths & dead staging dirs only when applying, honoring package refs.
            if not dry_run:
                store.cleanup_orphan_media_pending_paths(is_external_protected=_is_pkg_protected)
                store.cleanup_orphan_media_staging_dirs(allow_fencing_downloading=False)

            # 3) Stream media_files and pending_file_path rows from ArchiveStore into disk catalog (O(1) RAM).
            for raw_active in store.iter_active_media_file_paths():
                resolved = Path(raw_active).expanduser().resolve()
                _protect_resolved_path(resolved, "active")
                if resolved.is_relative_to(media_root):
                    try:
                        st = resolved.lstat()
                    except OSError:
                        continue
                    if os.path.isfile(resolved) and not os.path.islink(resolved):
                        scratch_conn.execute(
                            """
                            INSERT OR IGNORE INTO active_files(path, dev, size, ino, nlink, blocks)
                            VALUES (?, ?, ?, ?, ?, ?)
                            """,
                            (
                                str(resolved),
                                int(st.st_dev),
                                int(st.st_size),
                                int(st.st_ino),
                                int(st.st_nlink),
                                int(getattr(st, "st_blocks", 0)),
                            ),
                        )

            pending_count = 0
            for raw_pending in store.iter_pending_media_file_paths():
                for parsed in _parse_pending_paths(raw_pending):
                    pending_count += 1
                    _protect_resolved_path(Path(parsed).expanduser().resolve(), "pending")
            scratch_conn.commit()

            active_count = int(
                scratch_conn.execute("SELECT COUNT(*) FROM active_files").fetchone()[0]
            )
            package_count = int(
                scratch_conn.execute(
                    "SELECT COUNT(*) FROM protected_paths WHERE source_kind = 'package'"
                ).fetchone()[0]
            )

            unref_count = 0
            unref_logical_bytes = 0
            sample_paths: list[str] = []

            for dirpath, dirnames, filenames in os.walk(media_root, followlinks=False):
                dirnames[:] = [
                    d
                    for d in sorted(dirnames)
                    if not d.startswith(".part-")
                    and not d.startswith(".quarantine")
                    and not (Path(dirpath) / d).is_symlink()
                ]
                current_dir = Path(dirpath)
                if quarantine_root.is_relative_to(media_root) and (
                    current_dir == quarantine_root or current_dir.is_relative_to(quarantine_root)
                ):
                    continue
                for fname in sorted(filenames):
                    if fname.startswith(".dedup-") and fname.endswith(".tmp"):
                        continue
                    fpath = current_dir / fname
                    try:
                        st = fpath.lstat()
                    except OSError:
                        continue
                    if not os.path.isfile(fpath) or os.path.islink(fpath):
                        continue
                    resolved = fpath.resolve()
                    if not resolved.is_relative_to(media_root):
                        continue
                    resolved_str = str(resolved)
                    if (
                        scratch_conn.execute(
                            "SELECT 1 FROM protected_paths WHERE path = ? LIMIT 1",
                            (resolved_str,),
                        ).fetchone()
                        is not None
                    ):
                        continue
                    unref_count += 1
                    size = int(st.st_size)
                    unref_logical_bytes += size
                    if len(sample_paths) < 50:
                        sample_paths.append(resolved_str)
                    if (
                        scratch_conn.execute(
                            "SELECT 1 FROM protected_inodes WHERE dev = ? AND ino = ? LIMIT 1",
                            (int(st.st_dev), int(st.st_ino)),
                        ).fetchone()
                        is None
                    ):
                        alloc = int(getattr(st, "st_blocks", 0)) * 512 or size
                        scratch_conn.execute(
                            "INSERT OR REPLACE INTO unref_inodes(dev, ino, alloc_bytes) VALUES (?, ?, ?)",
                            (int(st.st_dev), int(st.st_ino), alloc),
                        )
                    if not dry_run and unreferenced_action in {"quarantine", "delete"}:
                        scratch_conn.execute(
                            "INSERT INTO unref_candidates(path, dev, ino, size) VALUES (?, ?, ?, ?)",
                            (resolved_str, int(st.st_dev), int(st.st_ino), size),
                        )
            scratch_conn.commit()

            unref_allocated_bytes = int(
                scratch_conn.execute("SELECT COALESCE(SUM(alloc_bytes), 0) FROM unref_inodes").fetchone()[0]
            )

            acted_unref = 0
            if not dry_run and unreferenced_action in {"quarantine", "delete"}:
                if (
                    unref_count > 0
                    and active_count == 0
                    and pending_count == 0
                    and package_count == 0
                    and store.total_message_count() == 0
                    and not allow_empty_archive
                ):
                    raise RuntimeError(
                        "Refusing destructive media cleanup against an empty archive "
                        "(0 messages and 0 tracked media references); pass allow_empty_archive=True "
                        "or --allow-empty-archive if intentional."
                    )
                for row in scratch_conn.execute("SELECT path, dev, ino FROM unref_candidates ORDER BY id ASC"):
                    candidate_str = str(row[0])
                    exp_dev = int(row[1])
                    exp_ino = int(row[2])

                    def _perform_fs_action(target: Path) -> bool:
                        if unreferenced_action == "quarantine":
                            rel = target.relative_to(media_root)
                            dest = quarantine_root / rel
                            dest.parent.mkdir(parents=True, exist_ok=True)
                            os.replace(target, dest)
                            _prune_empty_media_claim_dir(target.parent, media_root)
                            return True
                        if unreferenced_action == "delete":
                            target.unlink()
                            _prune_empty_media_claim_dir(target.parent, media_root)
                            return True
                        return False

                    if store.act_on_unreferenced_media_candidate(
                        candidate_str,
                        expected_dev=exp_dev,
                        expected_ino=exp_ino,
                        action=_perform_fs_action,
                        is_external_protected=_is_pkg_protected,
                        extra_daily_roots=extra_daily_roots,
                    ):
                        acted_unref += 1

            dedup_summary = {
                "duplicate_groups": 0,
                "duplicate_files": 0,
                "relinked_files": 0,
                "reclaimable_logical_bytes": 0,
                "reclaimable_allocated_bytes": 0,
            }
            if dedup_hardlinks:
                dedup_summary = _dedup_referenced_media_hardlinks_streaming(
                    scratch_conn,
                    dry_run=dry_run,
                )

            return {
                "media_dir": str(media_root),
                "dry_run": dry_run,
                "unreferenced_action": unreferenced_action,
                "quarantine_dir": str(quarantine_root) if unreferenced_action == "quarantine" else None,
                "dedup_hardlinks": dedup_hardlinks,
                "referenced_active_files": active_count,
                "protected_pending_files": pending_count,
                "protected_package_files": package_count,
                "package_ref_errors": package_ref_errors,
                "unreferenced": {
                    "count": unref_count,
                    "logical_bytes": unref_logical_bytes,
                    "allocated_bytes": unref_allocated_bytes,
                    "acted_count": acted_unref,
                    "sample_paths": sample_paths,
                },
                "dedup": dedup_summary,
            }
        finally:
            scratch_conn.close()


def upgrade_and_compact_database(
    config: "AppConfig",
    *,
    batch_size: int = 5_000,
    clear_expired_raw_json: bool = False,
    retention_days: int | None = None,
    clear_plain_text_raw_json: bool = False,
    prune_ok_operations_days: int | None = None,
    vacuum_into_path: str | Path | None = None,
    replace_database: bool = False,
) -> dict[str, Any]:
    """Run phased Schema v23 upgrade (with optional single-pass raw_json cleanup) and safe offline VACUUM INTO compaction."""
    if replace_database and vacuum_into_path is None:
        raise ValueError("replace_database=True requires vacuum_into_path")
    db_path = config.storage.database.expanduser().resolve()
    if not db_path.is_file() or db_path.stat().st_size == 0:
        raise FileNotFoundError(f"Archive database does not exist or is empty: {db_path}")
    if replace_database and vacuum_into_path is not None:
        target_parent = Path(vacuum_into_path).expanduser().resolve().parent
        target_parent.mkdir(parents=True, exist_ok=True)
        db_path.parent.mkdir(parents=True, exist_ok=True)
        if target_parent.stat().st_dev != db_path.parent.stat().st_dev:
            raise RuntimeError("vacuum_into_path must reside on the same filesystem as database for atomic --replace")

    effective_retention = retention_days or config.storage.raw_json_retention_days
    cutoff = raw_json_cutoff_for_retention(effective_retention) if clear_expired_raw_json else None
    before_bytes = db_path.stat().st_size if db_path.is_file() else 0

    pruned_ops = 0
    vacuum_result: dict[str, Any] | None = None
    replaced = False

    if replace_database:
        # Hold BOTH the advisory exclusive maintenance flock AND SQLite EXCLUSIVE lock
        # continuously across migration, VACUUM INTO, verification, WAL switch, and os.replace.
        with ArchiveStore.acquire_exclusive_maintenance_lock(db_path):
            store = ArchiveStore(db_path, _hold_shared_lock=False, create_if_missing=False)
            compact_target: Path | None = None
            try:
                store.initialize(
                    raw_json_cutoff_sent_at=cutoff,
                    clear_plain_text_raw_json=clear_plain_text_raw_json,
                    migration_batch_size=batch_size,
                )
                store.enter_exclusive_maintenance_mode()
                if prune_ok_operations_days is not None:
                    if prune_ok_operations_days < 1:
                        raise ValueError("prune_ok_operations_days must be at least 1")
                    pruned_ops = store.prune_ok_operation_events_before(
                        raw_json_cutoff_for_retention(prune_ok_operations_days),
                        batch_size=batch_size,
                    )
                checkpoint = store.wal_checkpoint_truncate()
                assert vacuum_into_path is not None
                vacuum_result = store.vacuum_into(vacuum_into_path, verify_fts=True)
                compact_target = Path(vacuum_result["target_path"]).resolve()
                # Retire -wal/-shm and hold EXCLUSIVE lock on the old inode THROUGH os.replace
                # so no external raw sqlite3 writer can commit to the old inode before rename.
                store.prepare_for_exclusive_replacement()
                wal_path = Path(f"{db_path}-wal")
                shm_path = Path(f"{db_path}-shm")
                if wal_path.is_file() and wal_path.stat().st_size > 0:
                    compact_target.unlink(missing_ok=True)
                    raise RuntimeError(f"Refusing to replace database with non-empty WAL file present: {wal_path}")
                wal_path.unlink(missing_ok=True)
                shm_path.unlink(missing_ok=True)
                os.replace(compact_target, db_path)
                replaced = True
            finally:
                store.close()

            verify_store = ArchiveStore(db_path, _hold_shared_lock=False)
            try:
                verify_store.initialize()
                final_state = verify_store.state()
            finally:
                verify_store.close()
    else:
        store = ArchiveStore(db_path, create_if_missing=False)
        try:
            store.initialize(
                raw_json_cutoff_sent_at=cutoff,
                clear_plain_text_raw_json=clear_plain_text_raw_json,
                migration_batch_size=batch_size,
            )
            if prune_ok_operations_days is not None:
                if prune_ok_operations_days < 1:
                    raise ValueError("prune_ok_operations_days must be at least 1")
                pruned_ops = store.prune_ok_operation_events_before(
                    raw_json_cutoff_for_retention(prune_ok_operations_days),
                    batch_size=batch_size,
                )
            checkpoint = store.wal_checkpoint_truncate()
            if vacuum_into_path is not None:
                vacuum_result = store.vacuum_into(vacuum_into_path, verify_fts=True)
            final_state = store.state()
        finally:
            store.close()

    after_bytes = db_path.stat().st_size if db_path.is_file() else 0
    return {
        "database": str(db_path),
        "schema_version": final_state["schema_version"],
        "last_event_seq": final_state["last_event_seq"],
        "message_count": final_state["message_count"],
        "before_bytes": before_bytes,
        "after_bytes": after_bytes,
        "clear_expired_raw_json": clear_expired_raw_json,
        "cutoff_sent_at": cutoff,
        "clear_plain_text_raw_json": clear_plain_text_raw_json,
        "pruned_ok_operation_events": pruned_ops,
        "checkpoint": checkpoint,
        "vacuum_into": vacuum_result,
        "replaced_database": replaced,
    }


def _resolve_package_run_root(daily_root: Path, pkg: dict[str, Any]) -> Path | None:
    pkg_id = str(pkg.get("run_id") or "").strip()
    if not pkg_id:
        return None
    raw_output_dir = str(pkg.get("output_dir") or "").strip()
    candidates: list[Path] = []
    if raw_output_dir:
        out_path = Path(raw_output_dir).expanduser().resolve()
        if out_path.name == pkg_id:
            candidates.append(out_path)
        elif out_path.name.startswith("attempt-") and out_path.parent.name == pkg_id:
            candidates.append(out_path.parent)
    pkg_date = str(pkg.get("date") or "").strip()
    if pkg_date:
        candidates.append((daily_root / pkg_date / pkg_id).resolve())
    for candidate in candidates:
        if candidate.name == pkg_id and candidate != daily_root and candidate.is_relative_to(daily_root):
            return candidate
    return None


def _dir_usage(root: Path) -> tuple[int, int, int]:
    logical = 0
    allocated_by_inode: dict[tuple[int, int], int] = {}
    files = 0
    for dirpath, _dirnames, filenames in os.walk(root, followlinks=False):
        for fname in filenames:
            fpath = Path(dirpath) / fname
            try:
                st = fpath.lstat()
            except OSError:
                continue
            if os.path.islink(fpath):
                continue
            files += 1
            logical += int(st.st_size)
            allocated_by_inode[(st.st_dev, st.st_ino)] = (
                int(getattr(st, "st_blocks", 0)) * 512 or int(st.st_size)
            )
    return logical, sum(allocated_by_inode.values()), files


def _populate_retained_package_media_paths(
    store: ArchiveStore,
    config: "AppConfig | None",
    *,
    on_ref: Any,
) -> list[str]:
    candidate_json_files: dict[Path, None] = {}
    for db_pkg_json in store.list_retained_package_json_paths():
        p = Path(db_pkg_json).expanduser().resolve()
        if p.exists():
            candidate_json_files[p] = None

    roots: list[Path] = []
    if config is not None:
        roots.append((config.daily.output_dir or (config.storage.data_dir / "daily-packages")).expanduser().resolve())
    default_root = (store.database_path.expanduser().resolve().parent / "daily-packages").resolve()
    if default_root not in roots:
        roots.append(default_root)

    for daily_root in roots:
        if not daily_root.is_dir():
            continue
        for pkg_json in daily_root.rglob("package.json"):
            if ".quarantine" in pkg_json.parts:
                continue
            candidate_json_files[pkg_json.resolve()] = None

    errors: list[str] = []
    for pkg_json in sorted(candidate_json_files):
        try:
            st_before = pkg_json.stat()
        except FileNotFoundError:
            continue
        except OSError as exc:
            errors.append(f"{pkg_json}: {exc}")
            continue
        refs, err = collect_package_json_media_refs(pkg_json)
        if err is not None:
            errors.append(f"{pkg_json}: {err}")
            continue
        try:
            st_after = pkg_json.stat()
            if (int(st_before.st_mtime_ns), int(st_before.st_size)) == (
                int(st_after.st_mtime_ns),
                int(st_after.st_size),
            ):
                store.prime_package_json_media_refs_cache(
                    pkg_json,
                    mtime_ns=int(st_after.st_mtime_ns),
                    size=int(st_after.st_size),
                    refs=refs,
                )
        except OSError:
            pass
        for ref in refs:
            on_ref(Path(ref))
    return errors


def _media_root_has_cleanup_targets(media_root: Path, quarantine_root: Path) -> bool:
    for dirpath, dirnames, filenames in os.walk(media_root, followlinks=False):
        current_dir = Path(dirpath)
        if quarantine_root.is_relative_to(media_root) and (
            current_dir == quarantine_root or current_dir.is_relative_to(quarantine_root)
        ):
            dirnames[:] = []
            continue
        kept_dirs: list[str] = []
        for d in sorted(dirnames):
            if d.startswith(".quarantine") or (current_dir / d).is_symlink():
                continue
            if d.startswith(".part-"):
                return True
            kept_dirs.append(d)
        dirnames[:] = kept_dirs
        for fname in filenames:
            if fname.startswith(".dedup-") and fname.endswith(".tmp"):
                continue
            fpath = current_dir / fname
            try:
                if os.path.isfile(fpath) and not os.path.islink(fpath):
                    return True
            except OSError:
                continue
    return False


def _prune_empty_media_claim_dir(parent: Path, media_root: Path) -> None:
    if parent != media_root and parent.name.startswith("mdj_") and "-t" in parent.name:
        try:
            parent.rmdir()
        except OSError:
            pass


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(_HASH_CHUNK_BYTES)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _dedup_referenced_media_hardlinks_streaming(
    scratch_conn: sqlite3.Connection,
    *,
    dry_run: bool,
) -> dict[str, int]:
    duplicate_groups = 0
    duplicate_files = 0
    relinked_files = 0
    reclaimable_logical_bytes = 0
    reclaimable_allocated_bytes = 0

    read_cur = scratch_conn.cursor()
    write_cur = scratch_conn.cursor()
    read_cur.execute(
        """
        SELECT af.path, af.dev, af.size
        FROM active_files af
        JOIN (
          SELECT dev, size
          FROM active_files
          WHERE size > 0
          GROUP BY dev, size
          HAVING COUNT(*) >= 2 AND COUNT(DISTINCT ino) >= 2
        ) cand ON cand.dev = af.dev AND cand.size = af.size
        ORDER BY af.size DESC, af.dev ASC, af.path ASC
        """
    )
    for path_raw, dev_raw, size_raw in read_cur:
        dev = int(dev_raw)
        size = int(size_raw)
        p = Path(str(path_raw))
        try:
            st = p.lstat()
        except OSError:
            continue
        if not os.path.isfile(p) or os.path.islink(p) or int(st.st_dev) != dev or int(st.st_size) != size:
            continue
        ino = int(st.st_ino)
        cached = write_cur.execute(
            "SELECT sha256 FROM inode_hashes WHERE dev = ? AND ino = ?",
            (dev, ino),
        ).fetchone()
        if cached is not None:
            digest = str(cached[0])
        else:
            try:
                digest = _sha256_file(p)
            except OSError:
                continue
            write_cur.execute(
                "INSERT OR REPLACE INTO inode_hashes(dev, ino, sha256) VALUES (?, ?, ?)",
                (dev, ino, digest),
            )
        write_cur.execute(
            """
            INSERT INTO dedup_entries(dev, size, sha256, ino, nlink, blocks, path)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (dev, size, digest, ino, int(st.st_nlink), int(getattr(st, "st_blocks", 0)), str(p)),
        )
    scratch_conn.commit()

    group_cur = scratch_conn.cursor()
    dup_cur = scratch_conn.cursor()
    group_cur.execute(
        """
        SELECT dev, size, sha256
        FROM dedup_entries
        GROUP BY dev, size, sha256
        HAVING COUNT(*) >= 2 AND COUNT(DISTINCT ino) >= 2
        ORDER BY size DESC, dev ASC, sha256 ASC
        """
    )
    for dev_raw, size_raw, digest_raw in group_cur:
        dev = int(dev_raw)
        size = int(size_raw)
        digest = str(digest_raw)
        keeper_row = scratch_conn.execute(
            """
            SELECT path, ino
            FROM dedup_entries
            WHERE dev = ? AND size = ? AND sha256 = ?
            ORDER BY nlink DESC, path ASC
            LIMIT 1
            """,
            (dev, size, digest),
        ).fetchone()
        if keeper_row is None:
            continue
        keeper_path = Path(str(keeper_row[0]))
        keeper_ino = int(keeper_row[1])
        duplicate_groups += 1
        last_seen_ino: int | None = None

        dup_cur.execute(
            """
            SELECT path, ino, nlink, blocks
            FROM dedup_entries
            WHERE dev = ? AND size = ? AND sha256 = ? AND ino != ?
            ORDER BY ino ASC, path ASC
            """,
            (dev, size, digest, keeper_ino),
        )
        for dup_path_raw, dup_ino_raw, dup_nlink_raw, dup_blocks_raw in dup_cur:
            dup_path = Path(str(dup_path_raw))
            dup_ino = int(dup_ino_raw)
            duplicate_files += 1
            if dup_ino != last_seen_ino:
                last_seen_ino = dup_ino
                reclaimable_logical_bytes += size
                if int(dup_nlink_raw) == 1:
                    reclaimable_allocated_bytes += int(dup_blocks_raw) * 512 or size
            if dry_run:
                continue
            tmp_link = dup_path.parent / f".dedup-{uuid.uuid4().hex[:10]}.tmp"
            try:
                cur_keeper = keeper_path.lstat()
                cur_dup = dup_path.lstat()
                if (
                    (int(cur_keeper.st_dev), int(cur_keeper.st_ino), int(cur_keeper.st_size)) != (dev, keeper_ino, size)
                    or (int(cur_dup.st_dev), int(cur_dup.st_ino), int(cur_dup.st_size)) != (dev, dup_ino, size)
                ):
                    continue
                os.link(keeper_path, tmp_link)
                linked_st = tmp_link.lstat()
                if int(linked_st.st_ino) != keeper_ino:
                    tmp_link.unlink(missing_ok=True)
                    continue
                os.replace(tmp_link, dup_path)
                relinked_files += 1
            except OSError:
                tmp_link.unlink(missing_ok=True)

    return {
        "duplicate_groups": duplicate_groups,
        "duplicate_files": duplicate_files,
        "relinked_files": relinked_files,
        "reclaimable_logical_bytes": reclaimable_logical_bytes,
        "reclaimable_allocated_bytes": reclaimable_allocated_bytes,
    }


def install_raw_json_cleanup_timer(
    config: "AppConfig",
    *,
    retention_days: int | None = None,
    on_calendar: str = "weekly",
    cli_path: str | None = None,
    vacuum: bool = False,
    activate: bool = False,
) -> dict[str, Any]:
    if config.config_path is None:
        return {"installed": False, "last_installed_at": None, "last_error": "config_path is required"}
    systemd_dir = _systemd_user_dir(config)
    try:
        systemd_dir.mkdir(parents=True, exist_ok=True)
        service_path = systemd_dir / f"{RAW_JSON_CLEANUP_SYSTEMD_BASENAME}.service"
        timer_path = systemd_dir / f"{RAW_JSON_CLEANUP_SYSTEMD_BASENAME}.timer"
        service_path.write_text(
            _raw_json_cleanup_service(config, retention_days=retention_days, cli_path=cli_path, vacuum=vacuum),
            encoding="utf-8",
        )
        timer_path.write_text(_raw_json_cleanup_timer(on_calendar=on_calendar), encoding="utf-8")
        if activate:
            subprocess.run(["systemctl", "--user", "daemon-reload"], check=True, capture_output=True, text=True)
            subprocess.run(
                ["systemctl", "--user", "enable", "--now", f"{RAW_JSON_CLEANUP_SYSTEMD_BASENAME}.timer"],
                check=True,
                capture_output=True,
                text=True,
            )
        return {
            "installed": True,
            "activated": activate,
            "service_path": str(service_path),
            "timer_path": str(timer_path),
            "last_installed_at": utc_now_iso(),
            "last_error": None,
        }
    except Exception as exc:
        return {"installed": False, "activated": False, "last_installed_at": None, "last_error": str(exc)}


def remove_raw_json_cleanup_timer(config: "AppConfig", *, activate: bool = False) -> dict[str, Any]:
    systemd_dir = _systemd_user_dir(config)
    service_path = systemd_dir / f"{RAW_JSON_CLEANUP_SYSTEMD_BASENAME}.service"
    timer_path = systemd_dir / f"{RAW_JSON_CLEANUP_SYSTEMD_BASENAME}.timer"
    try:
        if activate:
            subprocess.run(["systemctl", "--user", "disable", "--now", f"{RAW_JSON_CLEANUP_SYSTEMD_BASENAME}.timer"], check=False, capture_output=True, text=True)
        for path in (service_path, timer_path):
            if path.exists():
                path.unlink()
        if activate:
            subprocess.run(["systemctl", "--user", "daemon-reload"], check=True, capture_output=True, text=True)
        return {
            "removed": True,
            "activated": activate,
            "service_path": str(service_path),
            "timer_path": str(timer_path),
            "last_error": None,
        }
    except Exception as exc:
        return {"removed": False, "activated": activate, "last_error": str(exc)}


def _systemd_user_dir(config: "AppConfig") -> Path:
    return config.daily.systemd_user_dir or (Path.home() / ".config" / "systemd" / "user")


def _raw_json_cleanup_service(config: "AppConfig", *, retention_days: int | None, cli_path: str | None, vacuum: bool) -> str:
    config_path = str(config.config_path)
    command = [
        "/usr/bin/env",
        cli_path or config.daily.cli_path,
        "--workspace",
        str(app_workspace_dir(config)),
        "--config",
        config_path,
        "cleanup-raw-json",
    ]
    if retention_days is not None:
        command.extend(["--retention-days", str(retention_days)])
    if vacuum:
        command.append("--vacuum")
    exec_start = shlex.join(command)
    return "\n".join(
        [
            "[Unit]",
            "Description=tele-mess-core raw JSON cleanup",
            "",
            "[Service]",
            "Type=oneshot",
            f"WorkingDirectory={shlex.quote(str(app_workspace_dir(config)))}",
            "Environment=PYTHONUNBUFFERED=1",
            f"ExecStart={exec_start}",
            "",
        ]
    )


def _raw_json_cleanup_timer(*, on_calendar: str) -> str:
    return "\n".join(
        [
            "[Unit]",
            "Description=Run tele-mess-core raw JSON cleanup",
            "",
            "[Timer]",
            f"OnCalendar={on_calendar}",
            "Persistent=true",
            f"Unit={RAW_JSON_CLEANUP_SYSTEMD_BASENAME}.service",
            "",
            "[Install]",
            "WantedBy=timers.target",
            "",
        ]
    )
