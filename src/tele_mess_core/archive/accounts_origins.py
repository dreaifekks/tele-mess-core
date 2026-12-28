from __future__ import annotations

from tele_mess_core.archive.accounts import (
    AccountsMixin,
    _encode_auth_state_meta,
    _parse_auth_state_meta,
)
from tele_mess_core.archive.origins_policies import (
    OriginsPoliciesMixin,
    default_disabled_backup_policy,
    resolve_effective_policy,
)


class AccountsOriginsMixin(AccountsMixin, OriginsPoliciesMixin):
    """Account auth/generation fencing, chats, users, origins, backup policies, cursors, and participants."""


__all__ = [
    "AccountsMixin",
    "AccountsOriginsMixin",
    "OriginsPoliciesMixin",
    "_encode_auth_state_meta",
    "_parse_auth_state_meta",
    "default_disabled_backup_policy",
    "resolve_effective_policy",
]
