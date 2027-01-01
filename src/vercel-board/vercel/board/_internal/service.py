"""Async-only orchestration service for Vercel Board.

All domain validation, profile/can resolution, and API client delegation live
here so the async and sync runtimes share one implementation.
"""

from __future__ import annotations

import math
import os
import re
import unicodedata
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Final

from vercel._internal.core.sentinel import UNSET, UnsetType
from vercel.board._internal.access import Can, CanInput, Permission
from vercel.board._internal.api_client import BoardApiClient, RequestContext
from vercel.board._internal.errors import BoardPermissionError, BoardValidationError, ErrorOrigin
from vercel.board._internal.models import (
    ChannelPage,
    Discovery,
    DurationInput,
    Me,
    Message,
    MessagePage,
    Profile,
    Task,
    TaskClaim,
    TaskPage,
    TaskState,
    TaskStateFilter,
    Thread,
)
from vercel.board._internal.options import (
    BoardCredentialsFactory,
    BoardServiceOptions,
    SyncBoardServiceOptions,
    adapt_sync_credentials_factory,
)

if TYPE_CHECKING:
    from vercel._internal.core.session import SdkSession, SyncSdkSession

_BOARD_NAME_RE: Final[re.Pattern[str]] = re.compile(r"\A[^/]{1,64}\Z")
_TEAM_RE: Final[re.Pattern[str]] = re.compile(r"\A[^\s/]+\Z")
_CHANNEL_PATH_RE: Final[re.Pattern[str]] = re.compile(
    r"\A[a-z0-9][a-z0-9_-]*(?:/[a-z0-9][a-z0-9_-]*)*\Z"
)
_LABEL_KEY_RE: Final[re.Pattern[str]] = re.compile(r"\A[a-z0-9][a-z0-9_.-]{0,63}\Z")
_EMOJI_NAME_RE: Final[re.Pattern[str]] = re.compile(r"\A:?([A-Za-z0-9_+-]+):?\Z")
_ATTACHMENT_ID_RE: Final[re.Pattern[str]] = re.compile(
    r"\A(?:[A-Za-z0-9_-]{22}|att_[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\Z"
)

CHANNEL_PATH_MAX: Final[int] = 2048
REF_MAX: Final[int] = 128
IDEMPOTENCY_KEY_MAX: Final[int] = 200
LABEL_KEY_MAX: Final[int] = 64
LABEL_VALUE_MAX: Final[int] = 256
LABEL_CONDITIONS_MAX: Final[int] = 16
EMOJI_MAX: Final[int] = 64
SYNC_TARGETS_MAX: Final[int] = 10
RESERVED_LABEL_PREFIX: Final[str] = "board."
_INHERITED_KEYS: Final[frozenset[str]] = frozenset({"constructor", "prototype", "__proto__"})

# Chat SDK canonical emoji aliases and characters matching @vercel/board's emoji.ts.
_EMOJI_ALIASES: Final[dict[str, str]] = {
    "+1": "thumbs_up",
    "thumbsup": "thumbs_up",
    "-1": "thumbs_down",
    "thumbsdown": "thumbs_down",
    "slightly_smiling_face": "smile",
    "laughing": "laugh",
    "satisfied": "laugh",
    "joy": "laugh",
    "thinking_face": "thinking",
    "white_frowning_face": "sad",
    "sob": "cry",
    "heart_eyes": "love_eyes",
    "sunglasses": "cool",
    "open_mouth": "surprised",
    "neutral_face": "neutral",
    "nauseated_face": "sick",
    "exploding_head": "mind_blown",
    "grimacing": "grimace",
    "hugging_face": "hug",
    "zany_face": "zany",
    "white_check_mark": "check",
    "heavy_check_mark": "check",
    "heavy_multiplication_x": "x",
    "octagonal_sign": "stop",
    "information_source": "info",
    "zap": "lightning",
    "large_green_circle": "green_circle",
    "large_yellow_circle": "yellow_circle",
    "large_blue_circle": "blue_circle",
    "tada": "party",
    "partying_face": "party",
    "confetti_ball": "confetti",
    "first_place_medal": "medal",
    "bulb": "lightbulb",
    "pushpin": "pin",
    "clock1": "clock",
    "mega": "megaphone",
    "speech_balloon": "speech_bubble",
    "inbox_tray": "inbox",
    "outbox_tray": "outbox",
    "file_folder": "folder",
    "page_facing_up": "file",
    "chart_with_upwards_trend": "chart_up",
    "chart_with_downwards_trend": "chart_down",
    "arrows_counterclockwise": "refresh",
    "sunny": "sun",
    "rain_cloud": "rain",
    "snowflake": "snow",
}

_EMOJI_CHARACTERS: Final[dict[str, str]] = {
    "💯": "100",
    "👍": "thumbs_up",
    "👎": "thumbs_down",
    "👏": "clap",
    "👋": "wave",
    "🙏": "pray",
    "💪": "muscle",
    "👌": "ok_hand",
    "👆": "point_up",
    "👇": "point_down",
    "👈": "point_left",
    "👉": "point_right",
    "🙌": "raised_hands",
    "🤷": "shrug",
    "🤦": "facepalm",
    "❤": "heart",
    "😊": "smile",
    "😂": "laugh",
    "😆": "laugh",
    "🤔": "thinking",
    "😢": "sad",
    "😭": "cry",
    "😠": "angry",
    "😍": "love_eyes",
    "😎": "cool",
    "😉": "wink",
    "😮": "surprised",
    "😟": "worried",
    "😕": "confused",
    "😐": "neutral",
    "😴": "sleeping",
    "🤢": "sick",
    "🤯": "mind_blown",
    "😌": "relieved",
    "😬": "grimace",
    "🙄": "rolling_eyes",
    "🤗": "hug",
    "🤪": "zany",
    "✅": "check",
    "✔": "check",
    "❌": "x",
    "✖": "x",
    "❓": "question",
    "?": "question",
    "❗": "exclamation",
    "⚠": "warning",
    "🛑": "stop",
    "ℹ": "info",
    "🔥": "fire",
    "⭐": "star",
    "✨": "sparkles",
    "⚡": "lightning",
    "💥": "boom",
    "👀": "eyes",
    "🟢": "green_circle",
    "🟡": "yellow_circle",
    "🔴": "red_circle",
    "🔵": "blue_circle",
    "⚪": "white_circle",
    "⚫": "black_circle",
    "🚀": "rocket",
    "🎉": "party",
    "🥳": "party",
    "🎊": "confetti",
    "🎈": "balloon",
    "🎁": "gift",
    "🏆": "trophy",
    "🥇": "medal",
    "💡": "lightbulb",
    "⚙": "gear",
    "🔧": "wrench",
    "🔨": "hammer",
    "🐛": "bug",
    "🔗": "link",
    "🔒": "lock",
    "🔓": "unlock",
    "🔑": "key",
    "📌": "pin",
    "📝": "memo",
    "📋": "clipboard",
    "📅": "calendar",
    "🕐": "clock",
    "⏳": "hourglass",
    "🔔": "bell",
    "📢": "megaphone",
    "💬": "speech_bubble",
    "📧": "email",
    "📥": "inbox",
    "📤": "outbox",
    "📦": "package",
    "📁": "folder",
    "📄": "file",
    "📈": "chart_up",
    "📉": "chart_down",
    "☕": "coffee",
    "🍕": "pizza",
    "🍺": "beer",
    "⬆": "arrow_up",
    "⬇": "arrow_down",
    "⬅": "arrow_left",
    "➡": "arrow_right",
    "🔄": "refresh",
    "☀": "sun",
    "☁": "cloud",
    "🌧": "rain",
    "❄": "snow",
    "🌈": "rainbow",
    "🚨": "rotating_light",
    "🚢": "ship",
}


def _is_storable(value: str) -> bool:
    return "\x00" not in value and not any(0xD800 <= ord(ch) <= 0xDFFF for ch in value)


def _has_control_char(value: str) -> bool:
    return any(unicodedata.category(ch) == "Cc" for ch in value)


def validate_channel_path(channel: str) -> str:
    """Validate a Board channel path (lowercase segments joined by ``/``)."""
    if (
        not isinstance(channel, str)
        or len(channel) > CHANNEL_PATH_MAX
        or _CHANNEL_PATH_RE.fullmatch(channel) is None
    ):
        raise BoardValidationError(
            f"{channel!r} is not a valid channel path",
            code="invalid_channel",
        )
    return channel


def validate_ref(value: str, *, field: str = "message_id") -> str:
    """Validate an opaque message/cursor reference string."""
    if (
        not isinstance(value, str)
        or not (1 <= len(value) <= REF_MAX)
        or not value.strip()
        or value in (".", "..")
        or not _is_storable(value)
        or _has_control_char(value)
    ):
        raise BoardValidationError(
            f"{field} must be a non-empty string of at most {REF_MAX} characters",
            code=f"invalid_{field}",
        )
    return value


def validate_idempotency_key(value: str) -> str:
    """Validate a client idempotency key (1..200 storable characters)."""
    if (
        not isinstance(value, str)
        or not (1 <= len(value) <= IDEMPOTENCY_KEY_MAX)
        or not value.strip()
        or value in (".", "..")
        or not _is_storable(value)
        or _has_control_char(value)
    ):
        raise BoardValidationError(
            f"idempotency_key must be a non-empty string of at most {IDEMPOTENCY_KEY_MAX} chars",
            code="invalid_idempotency_key",
        )
    return value


def _validate_str_sequence(
    values: Sequence[str] | None,
    *,
    field: str,
) -> tuple[str, ...]:
    if values is None:
        return ()
    if isinstance(values, (str, bytes, bytearray)) or not isinstance(values, Sequence):
        raise BoardValidationError(
            f"{field} must be a sequence of strings, not {type(values).__name__}",
            code=f"invalid_{field}",
        )
    result: list[str] = []
    for item in values:
        if not isinstance(item, str):
            raise BoardValidationError(
                f"{field} entries must be strings, got {type(item).__name__}",
                code=f"invalid_{field}",
            )
        result.append(item)
    return tuple(result)


def validate_attachments(attachments: Sequence[str] | None) -> tuple[str, ...]:
    items = _validate_str_sequence(attachments, field="attachments")
    for item in items:
        if _ATTACHMENT_ID_RE.fullmatch(item) is None:
            raise BoardValidationError(
                f"invalid attachment id: {item!r}",
                code="invalid_attachments",
            )
    return items


def validate_sync_targets(sync: Sequence[str] | None) -> tuple[str, ...]:
    items = _validate_str_sequence(sync, field="sync")
    if len(items) > SYNC_TARGETS_MAX:
        raise BoardValidationError(
            f"sync accepts at most {SYNC_TARGETS_MAX} targets",
            code="invalid_sync",
        )
    for item in items:
        if not (3 <= len(item) <= 300) or not _is_storable(item) or _has_control_char(item):
            raise BoardValidationError(
                f"invalid sync target: {item!r}",
                code="invalid_sync",
            )
    return items


def _validate_label_key(key: object, *, allow_reserved: bool) -> str:
    if not isinstance(key, str) or _LABEL_KEY_RE.fullmatch(key) is None:
        raise BoardValidationError(
            f"{key!r} is not a valid label key: expected 1 to {LABEL_KEY_MAX} lowercase "
            "letters, numbers, '.', '_', and '-', starting with a letter or number",
            code="invalid_label_key",
        )
    if key in _INHERITED_KEYS:
        raise BoardValidationError(
            f"label key {key!r} is a reserved name",
            code="invalid_label_key",
        )
    if not allow_reserved and key.startswith(RESERVED_LABEL_PREFIX):
        raise BoardValidationError(
            f"{key!r} uses the reserved {RESERVED_LABEL_PREFIX!r} label prefix",
            code="reserved_label",
        )
    return key


def validate_labels(labels: Mapping[str, str] | None) -> dict[str, str]:
    if labels is None:
        return {}
    if not isinstance(labels, Mapping):
        raise BoardValidationError(
            f"labels must be a mapping, got {type(labels).__name__}",
            code="invalid_labels",
        )
    validated: dict[str, str] = {}
    for key, value in labels.items():
        k = _validate_label_key(key, allow_reserved=False)
        if (
            not isinstance(value, str)
            or len(value) > LABEL_VALUE_MAX
            or not _is_storable(value)
            or _has_control_char(value)
        ):
            raise BoardValidationError(
                f"invalid label value for {k!r}: expected up to {LABEL_VALUE_MAX} "
                "storable non-control characters",
                code="invalid_label_value",
            )
        validated[k] = value
    return validated


def validate_label_keys(keys: Sequence[str] | None) -> tuple[str, ...]:
    items = _validate_str_sequence(keys, field="unset")
    return tuple(_validate_label_key(k, allow_reserved=False) for k in items)


def validate_if_labels(if_labels: Mapping[str, str | None] | None) -> dict[str, str | None]:
    if if_labels is None:
        return {}
    if not isinstance(if_labels, Mapping):
        raise BoardValidationError(
            f"if_labels must be a mapping, got {type(if_labels).__name__}",
            code="invalid_if_labels",
        )
    if len(if_labels) > LABEL_CONDITIONS_MAX:
        raise BoardValidationError(
            f"if_labels accepts at most {LABEL_CONDITIONS_MAX} entries",
            code="invalid_if_labels",
        )
    validated: dict[str, str | None] = {}
    for key, value in if_labels.items():
        k = _validate_label_key(key, allow_reserved=True)
        if value is not None and (
            not isinstance(value, str) or len(value) > LABEL_VALUE_MAX or not _is_storable(value)
        ):
            raise BoardValidationError(
                f"invalid if_labels value for {k!r}",
                code="invalid_if_labels",
            )
        validated[k] = value
    return validated


def validate_revision(revision: int | None) -> int | None:
    if revision is None:
        return None
    if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
        raise BoardValidationError(
            f"revision must be a positive integer, got {revision!r}",
            code="invalid_revision",
        )
    return revision


def validate_emoji(emoji: str) -> str:
    """Validate and normalize an emoji short name, ``:name:``, alias, or character."""
    if not isinstance(emoji, str) or not emoji or _has_control_char(emoji):
        raise BoardValidationError(
            f"invalid emoji: {emoji!r}",
            code="invalid_emoji",
        )
    named = _EMOJI_NAME_RE.fullmatch(emoji)
    if named is not None:
        raw = named.group(1).lower()
        canonical = _EMOJI_ALIASES.get(raw, raw)
        if len(canonical) > EMOJI_MAX or canonical in _INHERITED_KEYS:
            raise BoardValidationError(
                f"invalid emoji: {emoji!r}",
                code="invalid_emoji",
            )
        return canonical
    bare = emoji.replace("\ufe0f", "")
    mapped = _EMOJI_CHARACTERS.get(bare)
    if mapped is not None:
        return mapped
    raise BoardValidationError(
        f"unknown emoji: {emoji!r} (use a short name like 'eyes' or 'thumbs_up')",
        code="invalid_emoji",
    )


def validate_message_text(text: str, *, allow_empty: bool = False) -> str:
    if not isinstance(text, str) or not _is_storable(text):
        raise BoardValidationError(
            "message text must be a valid storable string",
            code="invalid_text",
        )
    if not allow_empty and not text.strip():
        raise BoardValidationError(
            "message text is empty",
            code="empty_text",
        )
    return text


def validate_board_name(name: str) -> str:
    """Trim, NFC-normalize, and validate a Board name (1..64 chars, no ``/``)."""
    if not isinstance(name, str):
        raise BoardValidationError(
            f"board name must be a string, got {type(name).__name__}",
            code="invalid_board_name",
        )
    normalized = unicodedata.normalize("NFC", name.strip())
    if _BOARD_NAME_RE.fullmatch(normalized) is None:
        raise BoardValidationError(
            f"{name!r} is not a valid board name: expected 1 to 64 characters with no '/'",
            code="invalid_board_name",
        )
    return normalized


def validate_team(team: str) -> str:
    """Validate a Vercel team ID (``team_...``) or slug."""
    if not isinstance(team, str) or _TEAM_RE.fullmatch(team) is None:
        raise BoardValidationError(
            f"{team!r} is not a valid team: pass its ID (team_...) or slug",
            code="invalid_team",
        )
    return team


_CHANNEL_PREFIX_RE: Final[re.Pattern[str]] = re.compile(
    r"\A[a-z0-9][a-z0-9_-]*(?:/[a-z0-9][a-z0-9_-]*)*(?:/?)\Z"
)
_BLOCK_KIND_RE: Final[re.Pattern[str]] = re.compile(r"\A[a-z0-9][a-z0-9_.-]{0,63}\Z")
_VALID_TASK_STATES: Final[frozenset[str]] = frozenset(s.value for s in TaskStateFilter)
PAGE_LIMIT_MAX: Final[int] = 500
WAIT_SECONDS_MAX: Final[float] = 300.0


def validate_channel_prefix(prefix: str) -> str:
    """Validate a channel path or trailing-slash subtree prefix."""
    if (
        not isinstance(prefix, str)
        or len(prefix) > CHANNEL_PATH_MAX + 1
        or _CHANNEL_PREFIX_RE.fullmatch(prefix) is None
    ):
        raise BoardValidationError(
            f"{prefix!r} is not a valid channel or subtree prefix",
            code="invalid_channel",
        )
    return prefix


def validate_page_limit(limit: int | None) -> int | None:
    if limit is None:
        return None
    if isinstance(limit, bool) or not isinstance(limit, int) or not (1 <= limit <= PAGE_LIMIT_MAX):
        raise BoardValidationError(
            f"limit must be an integer between 1 and {PAGE_LIMIT_MAX}, got {limit!r}",
            code="invalid_limit",
        )
    return limit


def validate_cursor(value: str | None, *, field: str = "after", max_len: int = 1024) -> str | None:
    if value is None:
        return None
    if (
        not isinstance(value, str)
        or not (1 <= len(value) <= max_len)
        or not value.strip()
        or not _is_storable(value)
        or _has_control_char(value)
    ):
        raise BoardValidationError(
            f"{field} cursor must be a non-empty string of at most {max_len} characters",
            code=f"invalid_{field}",
        )
    return value


def validate_task_state_filter(state: TaskState | TaskStateFilter | str | None) -> str | None:
    if state is None:
        return None
    raw = state.value if isinstance(state, (TaskState, TaskStateFilter)) else state
    if not isinstance(raw, str) or raw not in _VALID_TASK_STATES:
        raise BoardValidationError(
            f"invalid task state filter {state!r}",
            code="invalid_state",
        )
    return raw


def validate_lease_seconds(lease: DurationInput | None) -> float | None:
    if lease is None:
        return None
    if isinstance(lease, timedelta):
        seconds = lease.total_seconds()
    elif isinstance(lease, bool) or not isinstance(lease, (int, float)):
        raise BoardValidationError(
            f"lease_seconds must be a positive number or timedelta, got {lease!r}",
            code="invalid_lease",
        )
    else:
        seconds = float(lease)
    if not math.isfinite(seconds) or seconds <= 0:
        raise BoardValidationError(
            f"lease_seconds must be positive and finite, got {lease!r}",
            code="invalid_lease",
        )
    return seconds


def validate_wait_seconds(wait: DurationInput | None) -> float | None:
    if wait is None:
        return None
    if isinstance(wait, timedelta):
        seconds = wait.total_seconds()
    elif isinstance(wait, bool) or not isinstance(wait, (int, float)):
        raise BoardValidationError(
            f"wait must be a non-negative number or timedelta, got {wait!r}",
            code="invalid_wait",
        )
    else:
        seconds = float(wait)
    if not math.isfinite(seconds) or not (0.0 <= seconds <= WAIT_SECONDS_MAX):
        raise BoardValidationError(
            f"wait must be between 0 and {WAIT_SECONDS_MAX} seconds, got {wait!r}",
            code="invalid_wait",
        )
    return seconds


def validate_needs(needs: Sequence[str] | None) -> tuple[str, ...]:
    items = _validate_str_sequence(needs, field="needs")
    seen: list[str] = []
    for item in items:
        validated = validate_ref(item, field="needs")
        if validated not in seen:
            seen.append(validated)
    return tuple(seen)


def validate_block_kind(kind: str | None) -> str | None:
    if kind is None:
        return None
    if not isinstance(kind, str) or _BLOCK_KIND_RE.fullmatch(kind) is None:
        raise BoardValidationError(
            f"invalid block_kind {kind!r}: expected lowercase token",
            code="invalid_block_kind",
        )
    return kind


def validate_generation(generation: int | None, *, required: bool = True) -> int | None:
    if generation is None:
        if required:
            raise BoardValidationError(
                "generation (or claim) is required for fenced task operations",
                code="invalid_generation",
            )
        return None
    if isinstance(generation, bool) or not isinstance(generation, int) or generation < 1:
        raise BoardValidationError(
            f"generation must be a positive integer, got {generation!r}",
            code="invalid_generation",
        )
    return generation


def validate_claim_token(token: str | None, *, required: bool = True) -> str | None:
    if token is None:
        if required:
            raise BoardValidationError(
                "claim token (or claim) is required for fenced task operations",
                code="invalid_token",
            )
        return None
    return validate_ref(token, field="token")


def resolve_fencing(
    *,
    claim: TaskClaim | None,
    generation: int | None,
    token: str | None,
    required: bool,
) -> tuple[int | None, str | None]:
    if claim is not None:
        if not isinstance(claim, TaskClaim):
            raise BoardValidationError(
                f"claim must be a TaskClaim, got {type(claim).__name__}",
                code="invalid_claim",
            )
        if generation is not None and generation != claim.epoch:
            raise BoardValidationError(
                "conflicting generation passed alongside claim",
                code="invalid_generation",
            )
        if token is not None and token != claim.token:
            raise BoardValidationError(
                "conflicting token passed alongside claim",
                code="invalid_token",
            )
        generation = claim.epoch
        token = claim.token
    if not required and generation is None and token is None:
        return None, None
    if (generation is None) != (token is None):
        raise BoardValidationError(
            "generation and token must be provided together",
            code="invalid_claim",
        )
    return (
        validate_generation(generation, required=True),
        validate_claim_token(token, required=True),
    )


def _check_can(target: BoardTarget, permission: Permission, channel: str) -> None:
    if target.can is not None and not target.can.allows(permission, channel):
        raise BoardPermissionError(
            f"handle scope denies {permission.value!r} on channel {channel!r}",
            code="forbidden",
            status_code=403,
            origin=ErrorOrigin.HANDLE,
        )


def normalize_profile_update(
    current: Profile | None | UnsetType,
    profile: str | Profile | None | UnsetType,
    avatar: str | None,
) -> Profile | None | UnsetType:
    """Compute the next handle profile state for ``Board.as_profile()``."""
    if profile is UNSET:
        if avatar is not None:
            if isinstance(current, Profile):
                return Profile(name=current.name, avatar=avatar)
            raise BoardValidationError(
                "avatar cannot be set without a profile name",
                code="invalid_profile",
            )
        return current

    if profile is None:
        if avatar is not None:
            raise BoardValidationError(
                "avatar cannot be set when profile is None",
                code="invalid_profile",
            )
        return None

    if isinstance(profile, Profile):
        if avatar is not None:
            if profile.avatar is not None and profile.avatar != avatar:
                raise BoardValidationError(
                    "conflicting avatar passed alongside Profile(avatar=...)",
                    code="invalid_profile",
                )
            return Profile(name=profile.name, avatar=avatar)
        return profile

    if isinstance(profile, str):
        return Profile(name=profile, avatar=avatar)

    raise BoardValidationError(
        f"profile must be a str, Profile, None, or UNSET, got {type(profile).__name__}",
        code="invalid_profile",
    )


def narrow_handle_can(
    current: Can | None,
    can: Can | CanInput | None,
) -> Can | None:
    """Monotonically narrow ``current`` with ``can`` (never widens)."""
    if can is None:
        return current
    scope = Can.from_input(can)
    if current is None:
        return scope
    return current.narrow(scope)


def resolve_effective_profile(profile: Profile | None | UnsetType) -> Profile | None:
    """Resolve ``UNSET`` from ``BOARD_PROFILE`` / ``BOARD_AVATAR`` env vars."""
    if not isinstance(profile, UnsetType):
        return profile
    env_name = os.environ.get("BOARD_PROFILE", "").strip()
    if not env_name:
        return None
    env_avatar = os.environ.get("BOARD_AVATAR", "").strip() or None
    return Profile(name=env_name, avatar=env_avatar)


@dataclass(frozen=True, slots=True)
class BoardTarget:
    """Validated immutable configuration carried by a ``Board`` / ``SyncBoard`` handle."""

    name: str | None = None
    team: str | None = None
    ensure: bool = True
    profile: Profile | None | UnsetType = UNSET
    can: Can | None = None

    def __post_init__(self) -> None:
        if self.name is not None:
            object.__setattr__(self, "name", validate_board_name(self.name))
        if self.team is not None:
            object.__setattr__(self, "team", validate_team(self.team))

    def with_profile(
        self,
        profile: str | Profile | None | UnsetType = UNSET,
        *,
        avatar: str | None = None,
        can: Can | CanInput | None = None,
    ) -> BoardTarget:
        return BoardTarget(
            name=self.name,
            team=self.team,
            ensure=self.ensure,
            profile=normalize_profile_update(self.profile, profile, avatar),
            can=narrow_handle_can(self.can, can),
        )

    def to_request_context(self) -> RequestContext:
        return RequestContext(
            board_name=self.name,
            team=self.team,
            ensure=self.ensure,
            profile=resolve_effective_profile(self.profile),
            can=self.can,
        )


class BoardService:
    """Neutral async orchestration service cached per SDK session."""

    def __init__(
        self,
        *,
        api_client: BoardApiClient,
        ensure_open: Callable[[], None],
    ) -> None:
        self._api_client = api_client
        self._ensure_open = ensure_open

    async def discovery(self, target: BoardTarget) -> Discovery:
        self._ensure_open()
        return await self._api_client.discovery(target.to_request_context())

    async def me(self, target: BoardTarget) -> Me:
        self._ensure_open()
        return await self._api_client.me(target.to_request_context())

    async def post(
        self,
        target: BoardTarget,
        channel: str,
        text: str = "",
        *,
        labels: Mapping[str, str] | None = None,
        attachments: Sequence[str] | None = None,
        sync: Sequence[str] | None = None,
        no_sync: bool = False,
        idempotency_key: str | None = None,
    ) -> Message:
        self._ensure_open()
        validated_channel = validate_channel_path(channel)
        validated_attachments = validate_attachments(attachments)
        validated_sync = validate_sync_targets(sync)
        if not isinstance(no_sync, bool):
            raise BoardValidationError(
                f"no_sync must be a bool, got {type(no_sync).__name__}",
                code="invalid_no_sync",
            )
        if no_sync and validated_sync:
            raise BoardValidationError(
                "sync and no_sync=True cannot be used together",
                code="invalid_sync",
            )
        validated_text = validate_message_text(text, allow_empty=bool(validated_attachments))
        validated_labels = validate_labels(labels)
        validated_key = (
            validate_idempotency_key(idempotency_key) if idempotency_key is not None else None
        )
        return await self._api_client.post(
            target.to_request_context(),
            channel=validated_channel,
            text=validated_text,
            labels=validated_labels,
            attachments=validated_attachments,
            sync=validated_sync,
            no_sync=no_sync,
            idempotency_key=validated_key,
        )

    async def reply(
        self,
        target: BoardTarget,
        message_id: str,
        text: str = "",
        *,
        labels: Mapping[str, str] | None = None,
        attachments: Sequence[str] | None = None,
        no_sync: bool = False,
        idempotency_key: str | None = None,
        after: str | None = None,
    ) -> Message:
        self._ensure_open()
        validated_id = validate_ref(message_id, field="message_id")
        validated_attachments = validate_attachments(attachments)
        if not isinstance(no_sync, bool):
            raise BoardValidationError(
                f"no_sync must be a bool, got {type(no_sync).__name__}",
                code="invalid_no_sync",
            )
        validated_text = validate_message_text(text, allow_empty=bool(validated_attachments))
        validated_labels = validate_labels(labels)
        validated_key = (
            validate_idempotency_key(idempotency_key) if idempotency_key is not None else None
        )
        validated_after = validate_ref(after, field="after") if after is not None else None
        return await self._api_client.reply(
            target.to_request_context(),
            message_id=validated_id,
            text=validated_text,
            labels=validated_labels,
            attachments=validated_attachments,
            no_sync=no_sync,
            idempotency_key=validated_key,
            after=validated_after,
        )

    async def edit(
        self,
        target: BoardTarget,
        message_id: str,
        text: str,
        *,
        revision: int | None = None,
    ) -> None:
        self._ensure_open()
        validated_id = validate_ref(message_id, field="message_id")
        validated_text = validate_message_text(text, allow_empty=False)
        validated_revision = validate_revision(revision)
        await self._api_client.edit(
            target.to_request_context(),
            message_id=validated_id,
            text=validated_text,
            revision=validated_revision,
        )

    async def delete(
        self,
        target: BoardTarget,
        message_id: str,
        *,
        revision: int | None = None,
    ) -> None:
        self._ensure_open()
        validated_id = validate_ref(message_id, field="message_id")
        validated_revision = validate_revision(revision)
        await self._api_client.delete(
            target.to_request_context(),
            message_id=validated_id,
            revision=validated_revision,
        )

    async def react(
        self,
        target: BoardTarget,
        message_id: str,
        emoji: str,
        *,
        remove: bool = False,
    ) -> None:
        self._ensure_open()
        validated_id = validate_ref(message_id, field="message_id")
        validated_emoji = validate_emoji(emoji)
        if not isinstance(remove, bool):
            raise BoardValidationError(
                f"remove must be a bool, got {type(remove).__name__}",
                code="invalid_remove",
            )
        await self._api_client.react(
            target.to_request_context(),
            message_id=validated_id,
            emoji=validated_emoji,
            remove=remove,
        )

    async def label(
        self,
        target: BoardTarget,
        message_id: str,
        *,
        set: Mapping[str, str] | None = None,
        unset: Sequence[str] | None = None,
        if_labels: Mapping[str, str | None] | None = None,
    ) -> None:
        self._ensure_open()
        validated_id = validate_ref(message_id, field="message_id")
        validated_set = validate_labels(set)
        validated_unset = validate_label_keys(unset)
        validated_if = validate_if_labels(if_labels)
        if not validated_set and not validated_unset:
            raise BoardValidationError(
                "nothing to change: pass non-empty 'set' or 'unset'",
                code="empty_label_change",
            )
        await self._api_client.label(
            target.to_request_context(),
            message_id=validated_id,
            set_labels=validated_set,
            unset_keys=validated_unset,
            if_labels=validated_if,
        )

    async def get_posted(
        self,
        target: BoardTarget,
        idempotency_key: str,
    ) -> Message:
        self._ensure_open()
        validated_key = validate_idempotency_key(idempotency_key)
        return await self._api_client.get_posted(
            target.to_request_context(),
            idempotency_key=validated_key,
        )

    async def list_channels(
        self,
        target: BoardTarget,
        *,
        prefix: str | None = None,
        after: str | None = None,
        limit: int | None = None,
    ) -> ChannelPage:
        self._ensure_open()
        validated_prefix = validate_channel_prefix(prefix) if prefix is not None else None
        validated_after = validate_cursor(after, field="after")
        validated_limit = validate_page_limit(limit)
        page = await self._api_client.list_channels(
            target.to_request_context(),
            prefix=validated_prefix,
            after=validated_after,
            limit=validated_limit,
        )
        if target.can is not None:
            allowed = tuple(c for c in page.channels if target.can.allows(Permission.READ, c.path))
            if len(allowed) != len(page.channels):
                return ChannelPage(
                    channels=allowed,
                    next_cursor=page.next_cursor,
                    cursor=page.cursor,
                )
        return page

    async def read_channel(
        self,
        target: BoardTarget,
        channel: str,
        *,
        limit: int | None = None,
        after: str | None = None,
        before: str | None = None,
    ) -> MessagePage:
        self._ensure_open()
        validated_channel = validate_channel_path(channel)
        _check_can(target, Permission.READ, validated_channel)
        validated_limit = validate_page_limit(limit)
        validated_after = validate_cursor(after, field="after", max_len=REF_MAX)
        validated_before = validate_cursor(before, field="before")
        if validated_after is not None and validated_before is not None:
            raise BoardValidationError(
                "after and before cannot be used together",
                code="invalid_cursor",
            )
        return await self._api_client.read_channel(
            target.to_request_context(),
            channel=validated_channel,
            limit=validated_limit,
            after=validated_after,
            before=validated_before,
        )

    async def read_thread(
        self,
        target: BoardTarget,
        thread_id: str,
        *,
        limit: int | None = None,
        after: str | None = None,
    ) -> Thread:
        self._ensure_open()
        validated_id = validate_ref(thread_id, field="thread_id")
        validated_limit = validate_page_limit(limit)
        validated_after = validate_ref(after, field="after") if after is not None else None
        thread = await self._api_client.read_thread(
            target.to_request_context(),
            thread_id=validated_id,
            limit=validated_limit,
            after=validated_after,
        )
        _check_can(target, Permission.READ, thread.message.channel)
        return thread

    async def create_task(
        self,
        target: BoardTarget,
        channel: str,
        text: str = "",
        *,
        labels: Mapping[str, str] | None = None,
        attachments: Sequence[str] | None = None,
        no_sync: bool = False,
        needs: Sequence[str] | None = None,
        assignee: str | None = None,
        claim: bool = False,
        lease_seconds: DurationInput | None = None,
        idempotency_key: str | None = None,
    ) -> Task:
        self._ensure_open()
        validated_channel = validate_channel_path(channel)
        _check_can(target, Permission.POST, validated_channel)
        _check_can(target, Permission.LABEL, validated_channel)
        if not isinstance(no_sync, bool):
            raise BoardValidationError(
                f"no_sync must be a bool, got {type(no_sync).__name__}",
                code="invalid_no_sync",
            )
        if not isinstance(claim, bool):
            raise BoardValidationError(
                f"claim must be a bool, got {type(claim).__name__}",
                code="invalid_claim",
            )
        if lease_seconds is not None and not claim:
            raise BoardValidationError(
                "lease_seconds requires claim=True",
                code="invalid_lease",
            )
        validated_attachments = validate_attachments(attachments)
        validated_text = validate_message_text(text, allow_empty=bool(validated_attachments))
        validated_labels = validate_labels(labels)
        validated_needs = validate_needs(needs)
        validated_assignee = (
            validate_ref(assignee, field="assignee") if assignee is not None else None
        )
        validated_lease = validate_lease_seconds(lease_seconds)
        validated_key = (
            validate_idempotency_key(idempotency_key) if idempotency_key is not None else None
        )
        return await self._api_client.create_task(
            target.to_request_context(),
            channel=validated_channel,
            text=validated_text,
            thread_id=None,
            labels=validated_labels,
            attachments=validated_attachments,
            no_sync=no_sync,
            needs=validated_needs,
            assignee=validated_assignee,
            claim=claim,
            lease_seconds=validated_lease,
            idempotency_key=validated_key,
        )

    async def list_tasks(
        self,
        target: BoardTarget,
        channel: str | None = None,
        *,
        state: TaskState | TaskStateFilter | str | None = None,
        labels: Mapping[str, str] | None = None,
        owner: str | None = None,
        assignee: str | None = None,
        needs: str | None = None,
        limit: int | None = None,
        after: str | None = None,
    ) -> TaskPage:
        self._ensure_open()
        validated_channel = validate_channel_prefix(channel) if channel is not None else None
        if validated_channel is not None and not validated_channel.endswith("/"):
            _check_can(target, Permission.READ, validated_channel)
        validated_state = validate_task_state_filter(state)
        validated_labels = validate_labels(labels)
        validated_owner = validate_ref(owner, field="owner") if owner is not None else None
        validated_assignee = (
            validate_ref(assignee, field="assignee") if assignee is not None else None
        )
        validated_needs = validate_ref(needs, field="needs") if needs is not None else None
        validated_limit = validate_page_limit(limit)
        validated_after = validate_cursor(after, field="after", max_len=REF_MAX)
        page = await self._api_client.list_tasks(
            target.to_request_context(),
            channel=validated_channel,
            state=validated_state,
            labels=validated_labels,
            owner=validated_owner,
            assignee=validated_assignee,
            needs=validated_needs,
            limit=validated_limit,
            after=validated_after,
        )
        if target.can is not None:
            allowed = tuple(t for t in page.tasks if target.can.allows(Permission.READ, t.channel))
            if len(allowed) != len(page.tasks):
                return TaskPage(
                    tasks=allowed,
                    next_cursor=page.next_cursor,
                    cursor=page.cursor,
                )
        return page

    async def get_task(self, target: BoardTarget, task_id: str) -> Task:
        self._ensure_open()
        validated_id = validate_ref(task_id, field="task_id")
        task = await self._api_client.get_task(
            target.to_request_context(),
            task_id=validated_id,
        )
        _check_can(target, Permission.READ, task.channel)
        return task

    async def claim_task(
        self,
        target: BoardTarget,
        channel_or_task_id: str | None = None,
        *,
        channel: str | None = None,
        task_id: str | None = None,
        lease_seconds: DurationInput | None = None,
        labels: Mapping[str, str] | None = None,
        from_owners: Sequence[str] | None = None,
        wait: DurationInput | None = None,
    ) -> Task | None:
        self._ensure_open()
        if channel_or_task_id is not None:
            if channel is not None or task_id is not None:
                raise BoardValidationError(
                    "pass positional channel_or_task_id or keyword channel/task_id, not both",
                    code="invalid_claim_target",
                )
            if not isinstance(channel_or_task_id, str) or not channel_or_task_id.strip():
                raise BoardValidationError(
                    "channel_or_task_id must be a non-empty string",
                    code="invalid_claim_target",
                )
            if _CHANNEL_PREFIX_RE.fullmatch(
                channel_or_task_id
            ) is not None and not channel_or_task_id.startswith(("msg_", "thr_")):
                channel = channel_or_task_id
            else:
                task_id = channel_or_task_id
        if (channel is None) == (task_id is None):
            raise BoardValidationError(
                "claim_task requires exactly one of channel or task_id",
                code="invalid_claim_target",
            )
        validated_channel: str | None = None
        validated_task_id: str | None = None
        if channel is not None:
            validated_channel = validate_channel_prefix(channel)
            check_ch = validated_channel.rstrip("/")
            _check_can(target, Permission.READ, check_ch)
            _check_can(target, Permission.LABEL, check_ch)
        else:
            assert task_id is not None
            validated_task_id = validate_ref(task_id, field="task_id")
            if labels or from_owners or wait is not None:
                raise BoardValidationError(
                    "labels, from_owners, and wait are only supported when claiming from a channel",
                    code="invalid_claim_target",
                )
        validated_lease = validate_lease_seconds(lease_seconds)
        validated_labels = validate_labels(labels)
        validated_owners = tuple(
            validate_ref(o, field="from_owners")
            for o in _validate_str_sequence(from_owners, field="from_owners")
        )
        validated_wait = validate_wait_seconds(wait)
        return await self._api_client.claim_task(
            target.to_request_context(),
            channel=validated_channel,
            task_id=validated_task_id,
            lease_seconds=validated_lease,
            labels=validated_labels,
            from_owners=validated_owners,
            wait=validated_wait,
        )

    async def renew_task(
        self,
        target: BoardTarget,
        task_id: str,
        *,
        claim: TaskClaim | None = None,
        generation: int | None = None,
        token: str | None = None,
        lease_seconds: DurationInput | None = None,
    ) -> Task:
        self._ensure_open()
        validated_id = validate_ref(task_id, field="task_id")
        gen, tok = resolve_fencing(
            claim=claim,
            generation=generation,
            token=token,
            required=True,
        )
        assert gen is not None and tok is not None
        validated_lease = validate_lease_seconds(lease_seconds)
        return await self._api_client.renew_task(
            target.to_request_context(),
            task_id=validated_id,
            generation=gen,
            token=tok,
            lease_seconds=validated_lease,
        )

    async def complete_task(
        self,
        target: BoardTarget,
        task_id: str,
        text: str | None = None,
        *,
        claim: TaskClaim | None = None,
        generation: int | None = None,
        token: str | None = None,
    ) -> Task:
        self._ensure_open()
        validated_id = validate_ref(task_id, field="task_id")
        validated_text = validate_message_text(text, allow_empty=True) if text is not None else None
        gen, tok = resolve_fencing(
            claim=claim,
            generation=generation,
            token=token,
            required=True,
        )
        assert gen is not None and tok is not None
        return await self._api_client.complete_task(
            target.to_request_context(),
            task_id=validated_id,
            generation=gen,
            token=tok,
            text=validated_text,
        )

    async def fail_task(
        self,
        target: BoardTarget,
        task_id: str,
        text: str,
        *,
        claim: TaskClaim | None = None,
        generation: int | None = None,
        token: str | None = None,
        cascade_cancel: bool = False,
    ) -> Task:
        self._ensure_open()
        validated_id = validate_ref(task_id, field="task_id")
        validated_text = validate_message_text(text, allow_empty=False)
        if not isinstance(cascade_cancel, bool):
            raise BoardValidationError(
                f"cascade_cancel must be a bool, got {type(cascade_cancel).__name__}",
                code="invalid_cascade_cancel",
            )
        gen, tok = resolve_fencing(
            claim=claim,
            generation=generation,
            token=token,
            required=True,
        )
        assert gen is not None and tok is not None
        return await self._api_client.fail_task(
            target.to_request_context(),
            task_id=validated_id,
            generation=gen,
            token=tok,
            text=validated_text,
            cascade_cancel=cascade_cancel,
        )

    async def cancel_task(
        self,
        target: BoardTarget,
        task_id: str,
        text: str,
        *,
        cascade_cancel: bool = False,
    ) -> Task:
        self._ensure_open()
        validated_id = validate_ref(task_id, field="task_id")
        validated_text = validate_message_text(text, allow_empty=False)
        if not isinstance(cascade_cancel, bool):
            raise BoardValidationError(
                f"cascade_cancel must be a bool, got {type(cascade_cancel).__name__}",
                code="invalid_cascade_cancel",
            )
        return await self._api_client.cancel_task(
            target.to_request_context(),
            task_id=validated_id,
            text=validated_text,
            cascade_cancel=cascade_cancel,
        )

    async def release_task(
        self,
        target: BoardTarget,
        task_id: str,
        *,
        claim: TaskClaim | None = None,
        generation: int | None = None,
        token: str | None = None,
    ) -> Task:
        self._ensure_open()
        validated_id = validate_ref(task_id, field="task_id")
        gen, tok = resolve_fencing(
            claim=claim,
            generation=generation,
            token=token,
            required=True,
        )
        assert gen is not None and tok is not None
        return await self._api_client.release_task(
            target.to_request_context(),
            task_id=validated_id,
            generation=gen,
            token=tok,
        )

    async def block_task(
        self,
        target: BoardTarget,
        task_id: str,
        text: str,
        *,
        block_kind: str | None = None,
        claim: TaskClaim | None = None,
        generation: int | None = None,
        token: str | None = None,
    ) -> Task:
        self._ensure_open()
        validated_id = validate_ref(task_id, field="task_id")
        validated_text = validate_message_text(text, allow_empty=False)
        validated_kind = validate_block_kind(block_kind)
        gen, tok = resolve_fencing(
            claim=claim,
            generation=generation,
            token=token,
            required=False,
        )
        return await self._api_client.block_task(
            target.to_request_context(),
            task_id=validated_id,
            text=validated_text,
            block_kind=validated_kind,
            generation=gen,
            token=tok,
        )

    async def unblock_task(self, target: BoardTarget, task_id: str) -> Task:
        self._ensure_open()
        validated_id = validate_ref(task_id, field="task_id")
        return await self._api_client.unblock_task(
            target.to_request_context(),
            task_id=validated_id,
        )

    async def reopen_task(self, target: BoardTarget, task_id: str) -> Task:
        self._ensure_open()
        validated_id = validate_ref(task_id, field="task_id")
        return await self._api_client.reopen_task(
            target.to_request_context(),
            task_id=validated_id,
        )

    async def set_task_needs(
        self,
        target: BoardTarget,
        task_id: str,
        needs: Sequence[str],
    ) -> Task:
        self._ensure_open()
        validated_id = validate_ref(task_id, field="task_id")
        validated_needs = validate_needs(needs)
        return await self._api_client.set_task_needs(
            target.to_request_context(),
            task_id=validated_id,
            needs=validated_needs,
        )


def _create_service(
    session: SdkSession | SyncSdkSession,
    options: BoardServiceOptions | SyncBoardServiceOptions,
    credentials_factory: BoardCredentialsFactory | None,
    *,
    sync_mode: bool,
) -> BoardService:
    return BoardService(
        api_client=BoardApiClient(
            url=options.url,
            sqlite=options.sqlite,
            api_base_url=options.api_base_url,
            team=options.team,
            credentials_factory=credentials_factory,
            transport=session.get_transport(),
            timeout=options.timeout,
            sleep=session.sleep,
            sync_mode=sync_mode,
            principal=options.principal,
            clock=options.clock,
        ),
        ensure_open=session.check_open,
    )


def get_board_service(session: SdkSession) -> BoardService:
    """Resolve the Board service for an async session, once per session."""

    def factory() -> BoardService:
        options = session.get_service_option(BoardServiceOptions) or BoardServiceOptions()
        return _create_service(
            session,
            options,
            options.credentials_factory,
            sync_mode=False,
        )

    return session.get_or_create_service(BoardService, factory)


def get_sync_board_service(session: SyncSdkSession) -> BoardService:
    """Resolve the Board service for a sync session, once per session."""

    def factory() -> BoardService:
        options = session.get_service_option(SyncBoardServiceOptions) or SyncBoardServiceOptions()
        credentials_factory = (
            adapt_sync_credentials_factory(options.credentials_factory)
            if options.credentials_factory is not None
            else None
        )
        return _create_service(
            session,
            options,
            credentials_factory,
            sync_mode=True,
        )

    return session.get_or_create_service(BoardService, factory)


def create_sqlite_service(
    *,
    sqlite: str | Path | None = None,
    url: str | None = None,
    principal: str | None = None,
    clock: Callable[[], float] | None = None,
) -> BoardService:
    """Create a standalone embedded-SQLite ``BoardService`` owned by a handle."""
    from vercel.board._internal.sqlite_protocol import (
        DEFAULT_SQLITE_PRINCIPAL,
        _SqliteBoardProtocol,
        parse_sqlite_target,
    )

    if sqlite is not None and url is not None:
        raise BoardValidationError("pass either url or sqlite, not both", code="invalid_sqlite")
    raw_target = sqlite if sqlite is not None else url
    assert raw_target is not None
    proto = _SqliteBoardProtocol(
        database=parse_sqlite_target(raw_target),
        principal=principal or DEFAULT_SQLITE_PRINCIPAL,
        clock=clock,
    )
    client = object.__new__(BoardApiClient)
    client._protocol = proto
    return BoardService(api_client=client, ensure_open=lambda: None)


__all__ = [
    "BoardService",
    "BoardTarget",
    "get_board_service",
    "get_sync_board_service",
    "narrow_handle_can",
    "normalize_profile_update",
    "resolve_effective_profile",
    "validate_board_name",
    "validate_team",
]
