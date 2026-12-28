from __future__ import annotations

from tele_mess_core.archive.media_queue_claim import MediaQueueClaimMixin
from tele_mess_core.archive.media_queue_jobs import MediaQueueJobsMixin


class MediaQueueMixin(MediaQueueJobsMixin, MediaQueueClaimMixin):
    """Media file records and persistent asynchronous media_download_jobs queue lifecycle."""


__all__ = [
    "MediaQueueClaimMixin",
    "MediaQueueJobsMixin",
    "MediaQueueMixin",
]
