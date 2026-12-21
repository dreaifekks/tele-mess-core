from __future__ import annotations

import shutil

from tele_mess_core.archive.accounts_origins import (
    AccountsOriginsMixin,
    _encode_auth_state_meta,
    _parse_auth_state_meta,
    default_disabled_backup_policy,
    resolve_effective_policy,
)
from tele_mess_core.archive.base import (
    ArchiveBaseMixin,
    LEGACY_SCHEMA_BASELINE,
    SCHEMA_VERSION,
    UPGRADE_PENDING_META,
    _bounded_limit,
    _like_pattern,
    _row_to_dict,
    _schema_object_names,
    _schema_sql,
    _schema_sql_parts,
)
from tele_mess_core.archive.compaction import (
    StorageCompactionMixin,
    _vacuum_verification_fingerprint,
)
from tele_mess_core.archive.daily_store import (
    DailyStoreMixin,
    _daily_message_point_from_row,
    _json_array_text,
    _normalize_tag,
    _summary_job_from_row,
    _summary_record_from_row,
    _summary_record_type,
    _tags_csv_from_json,
)
from tele_mess_core.archive.media_cleanup import (
    MediaCleanupMixin,
    _RACY_MTIME_WINDOW_NS,
    _encode_pending_paths,
    _parse_media_staging_dir_name,
    _parse_pending_paths,
    _unlink_file_confirmed,
    collect_package_json_media_refs,
)
from tele_mess_core.archive.media_queue import MediaQueueMixin
from tele_mess_core.archive.messages_sync import (
    MessagesSyncMixin,
    _MESSAGE_VIEW_COLUMNS,
    _MESSAGE_VIEW_JOINS,
    _fts_literal_query,
    _is_fts_query_syntax_error,
    _message_payload,
    _projected_event_from_message_row,
)


class ArchiveStore(
    ArchiveBaseMixin,
    AccountsOriginsMixin,
    MessagesSyncMixin,
    MediaQueueMixin,
    MediaCleanupMixin,
    DailyStoreMixin,
    StorageCompactionMixin,
):
    """SQLite-backed single-user Telegram archive store composed from cohesive domain mixins."""


__all__ = [
    "ArchiveStore",
    "LEGACY_SCHEMA_BASELINE",
    "SCHEMA_VERSION",
    "UPGRADE_PENDING_META",
    "collect_package_json_media_refs",
    "default_disabled_backup_policy",
    "resolve_effective_policy",
    "shutil",
]
