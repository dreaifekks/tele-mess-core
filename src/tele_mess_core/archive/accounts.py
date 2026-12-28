from __future__ import annotations

import json
from typing import (
    Any,
    Iterable,
)

try:
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]

from tele_mess_core.models import (
    AccountAuthRecord,
    AccountRecord,
    SOURCE_TELEGRAM,
    utc_now_iso,
)
from tele_mess_core.archive.base import _row_to_dict


class AccountsMixin:
    """Account records, auth state sequencing, and generation fencing."""

    def _upsert_account_unlocked(self, account: AccountRecord, now: str) -> None:
        self._conn.execute(
            """
            INSERT INTO accounts(source, account_id, display_name, kind, updated_at, raw_json)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(source, account_id) DO UPDATE SET
              display_name = excluded.display_name,
              kind = excluded.kind,
              updated_at = excluded.updated_at,
              raw_json = excluded.raw_json
            """,
            (account.source, account.account_id, account.display_name, account.kind, now, account.raw_json),
        )

    def upsert_account(self, account: AccountRecord) -> None:
        now = account.updated_at or utc_now_iso()
        seq_key = f"auth_state_seq:{account.source}:{account.account_id}"
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT value FROM meta WHERE key = ?",
                    (seq_key,),
                ).fetchone()
                existing_seq, existing_owner, _existing_epoch, existing_gen, existing_revoked, existing_active = (
                    _parse_auth_state_meta(row["value"] if row is not None else None)
                )
                if existing_owner == "__deleted__":
                    self._conn.execute(
                        """
                        INSERT INTO meta(key, value) VALUES (?, ?)
                        ON CONFLICT(key) DO UPDATE SET value = excluded.value
                        """,
                        (
                            seq_key,
                            _encode_auth_state_meta(
                                seq=existing_seq + 1,
                                owner="",
                                epoch=0,
                                generation=existing_gen,
                                revoked_owners=existing_revoked,
                                active_owners=existing_active,
                            ),
                        ),
                    )
                self._upsert_account_unlocked(account, now)
                self._conn.commit()
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def get_auth_state_seq(self, source: str, account_id: str) -> int:
        seq_key = f"auth_state_seq:{source}:{account_id}"
        seq, _owner, _epoch, _gen, _revoked, _active = _parse_auth_state_meta(self.get_meta(seq_key))
        return seq

    def get_account_generation(self, source: str, account_id: str) -> int:
        seq_key = f"auth_state_seq:{source}:{account_id}"
        _seq, _owner, _epoch, gen, _revoked, _active = _parse_auth_state_meta(self.get_meta(seq_key))
        return gen

    def _account_generation_matches_unlocked(
        self,
        source: str,
        account_id: str,
        expected_generation: int,
    ) -> bool:
        seq_key = f"auth_state_seq:{source}:{account_id}"
        row = self._conn.execute("SELECT value FROM meta WHERE key = ?", (seq_key,)).fetchone()
        _seq, owner, _epoch, gen, _revoked, _active = _parse_auth_state_meta(
            row["value"] if row is not None else None
        )
        return owner != "__deleted__" and gen == int(expected_generation)

    def account_generation_matches(
        self,
        source: str,
        account_id: str,
        *,
        expected_generation: int,
    ) -> bool:
        with self._lock:
            return self._account_generation_matches_unlocked(source, account_id, expected_generation)

    def upsert_account_auth(
        self,
        auth: AccountAuthRecord,
        *,
        expected_seq: int | None = None,
        owner_id: str | None = None,
        owner_epoch: int | None = None,
        expected_generation: int | None = None,
        extra_meta: dict[str, str] | None = None,
        account_record: AccountRecord | None = None,
    ) -> bool:
        now = auth.updated_at or utc_now_iso()
        seq_key = f"auth_state_seq:{auth.source}:{auth.account_id}"
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT value FROM meta WHERE key = ?",
                    (seq_key,),
                ).fetchone()
                existing_seq, existing_owner, existing_epoch, existing_gen, existing_revoked, existing_active = (
                    _parse_auth_state_meta(row["value"] if row is not None else None)
                )
                if owner_id is not None and (
                    existing_owner == "__deleted__" or owner_id in existing_revoked
                ):
                    self._conn.rollback()
                    return False
                if expected_generation is not None and int(expected_generation) != existing_gen:
                    self._conn.rollback()
                    return False
                if expected_seq is not None:
                    same_owner_newer = (
                        owner_id is not None
                        and existing_owner == owner_id
                        and owner_epoch is not None
                        and int(owner_epoch) > existing_epoch
                    )
                    if existing_seq != int(expected_seq) and not same_owner_newer:
                        self._conn.rollback()
                        return False
                elif (
                    owner_id is not None
                    and owner_epoch is not None
                    and existing_owner == owner_id
                    and int(owner_epoch) <= existing_epoch
                ):
                    self._conn.rollback()
                    return False
                target_seq = existing_seq + 1
                active_owners = list(existing_active)
                if owner_id:
                    if owner_id in active_owners:
                        active_owners.remove(owner_id)
                    active_owners.append(owner_id)
                meta_value = _encode_auth_state_meta(
                    seq=target_seq,
                    owner=owner_id or "",
                    epoch=int(owner_epoch) if owner_epoch is not None else 0,
                    generation=existing_gen,
                    revoked_owners=existing_revoked,
                    active_owners=active_owners,
                )
                self._conn.execute(
                    """
                    INSERT INTO meta(key, value) VALUES (?, ?)
                    ON CONFLICT(key) DO UPDATE SET value = excluded.value
                    """,
                    (seq_key, meta_value),
                )
                if extra_meta:
                    for key, value in extra_meta.items():
                        self._conn.execute(
                            """
                            INSERT INTO meta(key, value) VALUES (?, ?)
                            ON CONFLICT(key) DO UPDATE SET value = excluded.value
                            """,
                            (str(key), str(value)),
                        )
                self._conn.execute(
                    """
                    INSERT INTO account_auth(
                      source, account_id, auth_state, phone, session_name, session_dir,
                      last_error, updated_at, raw_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(source, account_id) DO UPDATE SET
                      auth_state = excluded.auth_state,
                      phone = excluded.phone,
                      session_name = excluded.session_name,
                      session_dir = excluded.session_dir,
                      last_error = excluded.last_error,
                      updated_at = excluded.updated_at,
                      raw_json = excluded.raw_json
                    """,
                    (
                        auth.source,
                        auth.account_id,
                        auth.auth_state,
                        auth.phone,
                        auth.session_name,
                        auth.session_dir,
                        auth.last_error,
                        now,
                        auth.raw_json,
                    ),
                )
                if account_record is not None:
                    self._upsert_account_unlocked(account_record, account_record.updated_at or now)
                self._conn.commit()
                return True
            except Exception:
                self._conn.rollback()
                raise

    def delete_management_account(self, source: str, account_id: str) -> int:
        deleted = 0
        deleted_job_ids: set[str] = set()
        seq_key = f"auth_state_seq:{source}:{account_id}"
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = utc_now_iso()
                seq_row = self._conn.execute(
                    "SELECT value FROM meta WHERE key = ?",
                    (seq_key,),
                ).fetchone()
                existing_seq, existing_owner, _existing_epoch, existing_gen, existing_revoked, existing_active = (
                    _parse_auth_state_meta(seq_row["value"] if seq_row is not None else None)
                )
                revoked = list(existing_revoked)
                for candidate in (*existing_active, existing_owner):
                    if candidate and candidate != "__deleted__":
                        if candidate in revoked:
                            revoked.remove(candidate)
                        revoked.append(candidate)
                if len(revoked) > 64:
                    revoked = revoked[-64:]
                self._conn.execute(
                    """
                    INSERT INTO meta(key, value) VALUES (?, ?)
                    ON CONFLICT(key) DO UPDATE SET value = excluded.value
                    """,
                    (
                        seq_key,
                        _encode_auth_state_meta(
                            seq=existing_seq + 1,
                            owner="__deleted__",
                            epoch=0,
                            generation=existing_gen + 1,
                            revoked_owners=revoked,
                            active_owners=(),
                        ),
                    ),
                )
                deleted_job_ids = {
                    str(row["job_id"])
                    for row in self._conn.execute(
                        "SELECT job_id FROM media_download_jobs WHERE source = ? AND account_id = ?",
                        (source, account_id),
                    ).fetchall()
                }
                pending_rows = self._conn.execute(
                    """
                    SELECT job_id, status, claim_token, pending_file_path
                    FROM media_download_jobs
                    WHERE source = ? AND account_id = ?
                      AND pending_file_path IS NOT NULL
                    """,
                    (source, account_id),
                ).fetchall()
                post_commit_account_jobs: list[tuple[str, int]] = []
                for row in pending_rows:
                    remaining = self._filter_unreferenced_pending_paths_unlocked(row["pending_file_path"])
                    if remaining is None:
                        self._conn.execute(
                            "UPDATE media_download_jobs SET pending_file_path = NULL WHERE job_id = ?",
                            (row["job_id"],),
                        )
                    else:
                        next_tok = int(row["claim_token"]) + (1 if str(row["status"]) == "downloading" else 0)
                        self._conn.execute(
                            """
                            UPDATE media_download_jobs
                            SET status = 'canceled',
                                replace_existing = 0,
                                claim_token = ?,
                                pending_file_path = ?,
                                next_attempt_at = NULL,
                                last_error = 'account deleted with pending file cleanup',
                                error_code = 'account_deleted',
                                updated_at = ?,
                                completed_at = COALESCE(completed_at, ?)
                            WHERE job_id = ?
                            """,
                            (next_tok, remaining, now, now, row["job_id"]),
                        )
                        post_commit_account_jobs.append((str(row["job_id"]), next_tok))
                for sql in (
                    "DELETE FROM account_auth WHERE source = ? AND account_id = ?",
                    "DELETE FROM origins WHERE source = ? AND account_id = ?",
                    "DELETE FROM backup_policies WHERE source = ? AND account_id = ?",
                    "DELETE FROM participants WHERE source = ? AND account_id = ?",
                    "DELETE FROM capture_cursors WHERE source = ? AND account_id = ?",
                    "DELETE FROM media_download_jobs WHERE source = ? AND account_id = ? AND pending_file_path IS NULL",
                    "DELETE FROM operation_events WHERE source = ? AND account_id = ?",
                    "DELETE FROM accounts WHERE source = ? AND account_id = ?",
                ):
                    cur = self._conn.execute(sql, (source, account_id))
                    deleted += max(cur.rowcount, 0)
                self._conn.commit()
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise
        for jid, tok in post_commit_account_jobs:
            cleared, _unlinked = self.cleanup_media_download_pending_path(
                jid,
                expected_claim_token=tok,
                require_downloading=False,
            )
            if cleared:
                deleted += 1
        if source == SOURCE_TELEGRAM:
            self.cleanup_orphan_media_staging_dirs(
                account_id=account_id,
                source=source,
                stale_seconds=0.0,
                include_deleted_accounts=False,
                allow_fencing_downloading=False,
            )
        elif deleted_job_ids:
            self.cleanup_orphan_media_staging_dirs(
                account_id=account_id,
                source=source,
                stale_seconds=0.0,
                include_deleted_accounts=False,
                allow_fencing_downloading=False,
                only_job_ids=deleted_job_ids,
            )
        return deleted

    def list_management_accounts(self) -> list[dict[str, Any]]:
        return self._management_accounts("", ())

    def get_management_account(self, source: str, account_id: str) -> dict[str, Any] | None:
        items = self._management_accounts("WHERE source = ? AND account_id = ?", (source, account_id))
        return items[0] if items else None

    def _management_accounts(self, where: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
        with self._lock:
            account_rows = self._conn.execute(
                f"""
                SELECT source, account_id, display_name, kind, updated_at, raw_json
                FROM accounts
                {where}
                ORDER BY source, account_id
                """,
                params,
            ).fetchall()
            auth_rows = self._conn.execute(
                f"""
                SELECT source, account_id, auth_state, phone, session_name, session_dir,
                       last_error, updated_at AS auth_updated_at, raw_json AS auth_raw_json
                FROM account_auth
                {where}
                ORDER BY source, account_id
                """,
                params,
            ).fetchall()

        items: dict[tuple[str, str], dict[str, Any]] = {}
        for row in account_rows:
            data = _row_to_dict(row, json_fields={"raw_json"})
            data.update(
                {
                    "auth_state": "unknown",
                    "phone": None,
                    "session_name": None,
                    "session_dir": None,
                    "last_error": None,
                    "auth_updated_at": None,
                    "auth_raw_json": None,
                }
            )
            items[(data["source"], data["account_id"])] = data
        for row in auth_rows:
            data = _row_to_dict(row, json_fields={"auth_raw_json"})
            key = (data["source"], data["account_id"])
            item = items.setdefault(
                key,
                {
                    "source": data["source"],
                    "account_id": data["account_id"],
                    "display_name": data["account_id"],
                    "kind": None,
                    "updated_at": data["auth_updated_at"],
                    "raw_json": None,
                },
            )
            item.update(
                {
                    "auth_state": data["auth_state"],
                    "phone": data["phone"],
                    "session_name": data["session_name"],
                    "session_dir": data["session_dir"],
                    "last_error": data["last_error"],
                    "auth_updated_at": data["auth_updated_at"],
                    "auth_raw_json": data["auth_raw_json"],
                }
            )
        return sorted(items.values(), key=lambda item: (item["source"], item["account_id"]))


def _parse_auth_state_meta(
    raw: str | None,
) -> tuple[int, str, int, int, tuple[str, ...], tuple[str, ...]]:
    if raw is None:
        return (0, "", 0, 0, (), ())
    text = str(raw).strip()
    if not text:
        return (0, "", 0, 0, (), ())
    if text.isdigit():
        return (int(text), "", 0, 0, (), ())
    try:
        parsed = json.loads(text)
    except Exception:
        return (0, "", 0, 0, (), ())
    if isinstance(parsed, dict):
        seq = int(parsed.get("seq") or 0)
        owner = str(parsed.get("owner") or "")
        epoch = int(parsed.get("epoch") or 0)
        generation = int(parsed.get("gen") or 0)
        revoked_raw = parsed.get("revoked_owners")
        revoked: tuple[str, ...] = (
            tuple(str(item) for item in revoked_raw if isinstance(item, str) and item)
            if isinstance(revoked_raw, list)
            else ()
        )
        active_raw = parsed.get("active_owners")
        active: tuple[str, ...] = (
            tuple(str(item) for item in active_raw if isinstance(item, str) and item)
            if isinstance(active_raw, list)
            else ()
        )
        return (seq, owner, epoch, generation, revoked, active)
    return (0, "", 0, 0, (), ())


def _encode_auth_state_meta(
    *,
    seq: int,
    owner: str,
    epoch: int,
    generation: int,
    revoked_owners: Iterable[str],
    active_owners: Iterable[str] = (),
) -> str:
    payload: dict[str, Any] = {
        "seq": int(seq),
        "owner": owner,
        "epoch": int(epoch),
        "gen": int(generation),
    }
    revoked_list = [str(item) for item in revoked_owners if item]
    if revoked_list:
        payload["revoked_owners"] = revoked_list[-64:]
    active_list = [str(item) for item in active_owners if item]
    if active_list:
        payload["active_owners"] = active_list[-64:]
    return json.dumps(payload, separators=(",", ":"))
