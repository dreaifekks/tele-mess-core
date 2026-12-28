from __future__ import annotations

from tele_mess_core.archive.daily_records_outbox import (
    DailyRecordsOutboxMixin,
    _daily_message_point_from_row,
    _json_array_text,
    _normalize_tag,
    _summary_job_from_row,
    _summary_record_from_row,
    _summary_record_type,
    _tags_csv_from_json,
)
from tele_mess_core.archive.daily_runs_jobs import DailyRunsJobsMixin


class DailyStoreMixin(DailyRunsJobsMixin, DailyRecordsOutboxMixin):
    """Daily package schedules/runs, Codex summary jobs/leases, structured message points, and delivery outbox."""


__all__ = [
    "DailyRecordsOutboxMixin",
    "DailyRunsJobsMixin",
    "DailyStoreMixin",
    "_daily_message_point_from_row",
    "_json_array_text",
    "_normalize_tag",
    "_summary_job_from_row",
    "_summary_record_from_row",
    "_summary_record_type",
    "_tags_csv_from_json",
]
