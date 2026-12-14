from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import TypedDict


class ProjectInfo(TypedDict):
    projectId: str
    teamId: str | None


@dataclass
class VercelTokenResponse:
    token: str


@dataclass
class Credentials:
    token: str
    project_id: str
    team_id: str


@dataclass(frozen=True)
class ExchangedToken:
    """A token that `exchange_vercel_oidc_token` obtained.

    Attributes:
        token: The new token, whose ``aud`` claim is the requested audience.
            It is left out of ``repr()``, so that printing or logging the
            result does not reveal it.
        expires_at: The time the token expires, in UTC, or ``None`` when that
            is unknown.
    """

    token: str = field(repr=False)
    expires_at: datetime | None
