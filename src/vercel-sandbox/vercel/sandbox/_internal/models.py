"""Public value types for the Sandbox API."""

from collections.abc import Iterable, Mapping
from datetime import timedelta
from enum import IntEnum, StrEnum
from pathlib import PurePosixPath
from subprocess import CalledProcessError
from types import MappingProxyType
from typing import (
    Annotated,
    Any,
    Final,
    Literal,
    Self,
    TypeAlias,
    TypeVar,
    cast,
    get_args,
)

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue as PydanticJsonValue,
    SkipValidation,
    StrictBytes,
    ValidationInfo,
    WrapSerializer,
    field_validator,
    model_serializer,
    model_validator,
)

from vercel import drives
from vercel._internal.core.region import ResolvedRegion
from vercel._internal.core.time import SECOND, coerce_duration, to_ms_int
from vercel.drives import DriveMount, DriveMountMode, DriveReference, DriveSnapshotHandle
from vercel.sandbox._internal.value_model import SandboxValueModel

JSONValue: TypeAlias = PydanticJsonValue
JSONObject: TypeAlias = dict[str, JSONValue]
PrivateSandboxParameters: TypeAlias = Mapping[str, JSONValue]
NO_PRIVATE_PARAMETERS: Final[PrivateSandboxParameters] = MappingProxyType({})
DurationInput: TypeAlias = int | float | timedelta | None
FailoverRegionsInput: TypeAlias = Iterable[str] | None
RemotePath: TypeAlias = str | PurePosixPath
_MIN_SNAPSHOT_EXPIRATION = timedelta(days=1)
_MAX_SNAPSHOT_EXPIRATION = timedelta(days=365 * 10)
_ZERO_DELTA = timedelta(0)


def _private_fields(parameters: PrivateSandboxParameters) -> JSONObject:
    result: JSONObject = {}
    for key, value in parameters.items():
        name = key.removeprefix("__")
        if key != name or name not in result:
            result[name] = _private_value(value)
    return result


def _private_value(value: JSONValue) -> JSONValue:
    if isinstance(value, dict):
        return _private_fields(value)
    if isinstance(value, list):
        return [_private_value(item) for item in value]
    return value


def normalize_private_parameters(
    operation: str, parameters: PrivateSandboxParameters
) -> JSONObject:
    """Validate and return private Sandbox API parameters."""
    for name in parameters:
        if not name.startswith("__"):
            raise TypeError(f"{operation}() got an unexpected keyword argument {name!r}")
    return dict(parameters)


def normalize_failover_regions(regions: FailoverRegionsInput) -> tuple[str, ...] | None:
    """Normalize sandbox failover regions while preserving explicit emptiness."""
    if regions is None:
        return None
    normalized = tuple(regions)
    if any(not isinstance(region, str) or not region for region in normalized):
        raise ValueError("failover_regions must contain non-empty strings")
    if len(set(normalized)) != len(normalized):
        raise ValueError("failover_regions must not contain duplicates")
    return normalized


_MappingValueT = TypeVar("_MappingValueT")
_FrozenMapping: TypeAlias = Annotated[
    Mapping[str, _MappingValueT],
    # Pydantic's Mapping validation already yields a fresh dict; just freeze it.
    AfterValidator(MappingProxyType),
    WrapSerializer(lambda value, handler: handler(dict(value))),
]


class NetworkPolicyMatcher(SandboxValueModel):
    """Match one request value using one comparison strategy."""

    kind: Literal["exact", "starts_with", "regex"]
    value: str
    __hash__ = None  # type: ignore[assignment]

    def __init__(self, kind: Literal["exact", "starts_with", "regex"], value: str) -> None:
        super().__init__(kind=kind, value=value)

    @classmethod
    def exact(cls, value: str) -> "NetworkPolicyMatcher":
        return cls("exact", value)

    @classmethod
    def starts_with(cls, value: str) -> "NetworkPolicyMatcher":
        return cls("starts_with", value)

    @classmethod
    def regex(cls, value: str) -> "NetworkPolicyMatcher":
        return cls("regex", value)


class NetworkPolicyKeyValueMatcher(SandboxValueModel):
    """Match a request header or query-string key/value pair."""

    key: NetworkPolicyMatcher | None = None
    value: NetworkPolicyMatcher | None = None
    __hash__ = None  # type: ignore[assignment]

    @model_validator(mode="after")
    def _validate(self) -> Self:
        if self.key is None and self.value is None:
            raise ValueError("key-value matcher requires a key or value matcher")
        return self


class NetworkPolicyRequestMatcher(SandboxValueModel):
    """Match selected dimensions of an outbound HTTP request."""

    path: NetworkPolicyMatcher | None = None
    method: tuple[str, ...] | None = None
    query: tuple[NetworkPolicyKeyValueMatcher, ...] | None = None
    headers: tuple[NetworkPolicyKeyValueMatcher, ...] | None = None
    __hash__ = None  # type: ignore[assignment]

    @model_validator(mode="after")
    def _validate(self) -> Self:
        if all(value is None for value in (self.path, self.method, self.query, self.headers)):
            raise ValueError("request matcher requires at least one matching dimension")
        for name in ("method", "query", "headers"):
            if getattr(self, name) == ():
                raise ValueError(f"request matcher {name} must not be empty")
        return self


class NetworkPolicyTransform(SandboxValueModel):
    """Inject authored headers into matching requests."""

    headers: _FrozenMapping[str] | None = None
    __hash__ = None  # type: ignore[assignment]


class NetworkPolicyResponse(SandboxValueModel):
    """Response returned by the network proxy without contacting the origin."""

    status_code: int
    headers: _FrozenMapping[str] | None = None
    body: str | None = None
    content_type: str | None = None
    __hash__ = None  # type: ignore[assignment]

    @field_validator("status_code", mode="before")
    @classmethod
    def _validate_status_code(cls, value: object) -> int:
        if type(value) is not int or not 200 <= value <= 599:
            raise ValueError("response status_code must be an integer between 200 and 599")
        return value

    # Pydantic lets TypeError propagate un-wrapped, preserving the pre-migration error type
    # (and rejecting bytes that lax ``str`` validation would otherwise decode).
    @field_validator("body", "content_type", mode="before")
    @classmethod
    def _require_str(cls, value: object, info: ValidationInfo) -> object:
        if value is not None and not isinstance(value, str):
            raise TypeError(f"response {info.field_name} must be a string")
        return value

    @field_validator("headers", mode="before")
    @classmethod
    def _require_str_headers(cls, value: object) -> object:
        if value is not None and any(
            not isinstance(name, str) or not isinstance(item, str)
            for name, item in dict(value).items()  # type: ignore[call-overload]
        ):
            raise TypeError("response headers must map strings to strings")
        return value

    @model_validator(mode="after")
    def _validate(self) -> Self:
        if self.body is not None and self.status_code in {204, 205, 304}:
            raise ValueError("response body is not allowed for status codes 204, 205, and 304")
        if self.body is not None and self.content_type is None:
            raise ValueError("response content_type is required when body is set")
        names = [name.lower() for name in self.headers or ()]
        if len(names) != len(set(names)):
            raise ValueError("response headers cannot contain duplicate names")
        proxy_managed = {"connection", "content-length", "transfer-encoding"}
        if any(name in proxy_managed for name in names):
            raise ValueError("response headers cannot set proxy-managed headers")
        return self


class NetworkPolicyRule(SandboxValueModel):
    """Configure one matched request action for a domain."""

    transform: tuple[NetworkPolicyTransform, ...] = ()
    match: NetworkPolicyRequestMatcher | None = None
    forward_url: str | None = None
    response: NetworkPolicyResponse | None = None
    __hash__ = None  # type: ignore[assignment]

    @model_validator(mode="after")
    def _validate(self) -> Self:
        handlers = sum(
            (bool(self.transform), self.forward_url is not None, self.response is not None)
        )
        if handlers != 1:
            raise ValueError(
                "network policy rule requires exactly one of transform, forward_url, or response"
            )
        return self


NetworkPolicyMatchDimension: TypeAlias = Literal["path", "method", "query", "headers"]


class NetworkPolicyInjectionRuleSummary(SandboxValueModel):
    """Redacted header-injection rule metadata returned by the Sandbox API."""

    domain: str
    header_names: tuple[str, ...] = ()
    match_dimensions: tuple[NetworkPolicyMatchDimension, ...] = ()


class NetworkPolicyForwardRuleSummary(SandboxValueModel):
    """Redacted forward rule metadata returned by the Sandbox API."""

    domain: str
    forward_url: str
    match_dimensions: tuple[NetworkPolicyMatchDimension, ...] = ()


class NetworkPolicyResponseRuleSummary(SandboxValueModel):
    """Redacted direct-response rule metadata returned by the Sandbox API."""

    domain: str
    status_code: int
    match_dimensions: tuple[NetworkPolicyMatchDimension, ...] = ()

    @field_validator("status_code", mode="before")
    @classmethod
    def _validate_status_code(cls, value: object) -> int:
        if type(value) is not int or not 200 <= value <= 599:
            raise ValueError("response rule summary status_code must be between 200 and 599")
        return value


class NetworkPolicySubnets(SandboxValueModel):
    """Configure allowed and denied network ranges."""

    allow: tuple[str, ...] | None = None
    deny: tuple[str, ...] | None = None
    __hash__ = None  # type: ignore[assignment]


class NetworkPolicy(SandboxValueModel):
    """Complete outbound policy authored for submission to the Sandbox API."""

    mode: Literal["allow-all", "deny-all", "custom"]
    allow: _FrozenMapping[tuple[NetworkPolicyRule, ...]]
    subnets: NetworkPolicySubnets | None = None
    __hash__ = None  # type: ignore[assignment]

    @classmethod
    def allow_all(cls) -> "NetworkPolicy":
        return cls(mode="allow-all", allow=MappingProxyType({}))

    @classmethod
    def deny_all(cls) -> "NetworkPolicy":
        return cls(mode="deny-all", allow=MappingProxyType({}))

    @classmethod
    def custom(
        cls,
        allow: (
            Mapping[str, Iterable[NetworkPolicyRule]]
            | Iterable[tuple[str, Iterable[NetworkPolicyRule]]]
        ) = (),
        subnets: NetworkPolicySubnets | None = None,
    ) -> "NetworkPolicy":
        # The field validator copies and freezes; only pair iterables need converting.
        mapping = allow if isinstance(allow, Mapping) else dict(allow)
        return cls(mode="custom", allow=mapping, subnets=subnets)

    @model_validator(mode="after")
    def _validate(self) -> Self:
        if self.mode != "custom" and (self.allow or self.subnets is not None):
            raise ValueError("simple network policy modes cannot include custom rules")
        return self


class NetworkPolicyReadback(SandboxValueModel):
    """Incomplete policy metadata; cannot be submitted as a network policy."""

    mode: Literal["allow-all", "deny-all", "custom"]
    allowed_domains: tuple[str, ...] = ()
    subnets: NetworkPolicySubnets | None = None
    injection_rules: tuple[NetworkPolicyInjectionRuleSummary, ...] = ()
    forward_rules: tuple[NetworkPolicyForwardRuleSummary, ...] = ()
    response_rules: tuple[NetworkPolicyResponseRuleSummary, ...] = ()


def _serialize_network_policy(network_policy: NetworkPolicy) -> JSONObject:
    if not isinstance(network_policy, NetworkPolicy):
        raise TypeError("network_policy must be a NetworkPolicy")
    if network_policy.mode != "custom":
        return {"mode": network_policy.mode}

    allow: dict[str, JSONValue] = {}
    for domain, rules in network_policy.allow.items():
        allow[domain] = [_serialize_network_policy_rule(rule) for rule in rules]
    result: JSONObject = {"allow": allow}
    if network_policy.subnets is not None:
        subnets: JSONObject = {}
        if network_policy.subnets.allow is not None:
            subnets["allow"] = list(network_policy.subnets.allow)
        if network_policy.subnets.deny is not None:
            subnets["deny"] = list(network_policy.subnets.deny)
        result["subnets"] = subnets
    return result


def _serialize_network_policy_rule(rule: NetworkPolicyRule) -> JSONObject:
    result: JSONObject = {}
    if rule.match is not None:
        result["match"] = _serialize_request_matcher(rule.match)
    if rule.transform:
        transforms: list[JSONValue] = []
        for transform in rule.transform:
            transform_data: JSONObject = {}
            if transform.headers is not None:
                transform_data["headers"] = dict(transform.headers)
            transforms.append(transform_data)
        result["transform"] = transforms
    if rule.forward_url is not None:
        result["forwardURL"] = rule.forward_url
    if rule.response is not None:
        response: JSONObject = {"statusCode": rule.response.status_code}
        if rule.response.headers is not None:
            response["headers"] = dict(rule.response.headers)
        if rule.response.body is not None:
            response["body"] = rule.response.body
        if rule.response.content_type is not None:
            response["contentType"] = rule.response.content_type
        result["response"] = response
    return result


def _serialize_request_matcher(matcher: NetworkPolicyRequestMatcher) -> JSONObject:
    result: JSONObject = {}
    if matcher.path is not None:
        result["path"] = _serialize_matcher(matcher.path)
    if matcher.method is not None:
        result["method"] = list(matcher.method)
    if matcher.query is not None:
        result["queryString"] = [_serialize_key_value_matcher(item) for item in matcher.query]
    if matcher.headers is not None:
        result["headers"] = [_serialize_key_value_matcher(item) for item in matcher.headers]
    return result


def _serialize_key_value_matcher(matcher: NetworkPolicyKeyValueMatcher) -> JSONObject:
    result: JSONObject = {}
    if matcher.key is not None:
        result["key"] = _serialize_matcher(matcher.key)
    if matcher.value is not None:
        result["value"] = _serialize_matcher(matcher.value)
    return result


def _serialize_matcher(matcher: NetworkPolicyMatcher) -> JSONObject:
    key = "startsWith" if matcher.kind == "starts_with" else matcher.kind
    return {key: matcher.value}


def _parse_network_policy(value: object) -> NetworkPolicyReadback | None:
    if value is None or isinstance(value, NetworkPolicyReadback):
        return value
    data = _mapping(value, "network policy")
    if "allow" in data or "subnets" in data:
        return _parse_domain_map_network_policy(data)

    mode = data.get("mode")
    if mode == "allow-all":
        return NetworkPolicyReadback(mode="allow-all")
    if mode == "deny-all":
        return NetworkPolicyReadback(mode="deny-all")
    if mode != "custom":
        raise ValueError("network policy mode must be allow-all, deny-all, or custom")
    return _parse_normalized_network_policy(data)


def _parse_domain_map_network_policy(data: Mapping[str, Any]) -> NetworkPolicyReadback:
    raw_allow = data.get("allow", {})
    if isinstance(raw_allow, Mapping):
        domains: list[str] = []
        for domain, raw_rules in raw_allow.items():
            domains.append(_string(domain, "network policy domain"))
            for item in _iterable(raw_rules, f"network policy rules for {domain!r}"):
                _parse_network_policy_rule(item)
    else:
        domains = [
            _string(domain, "network policy domain")
            for domain in _iterable(raw_allow, "network policy allow")
        ]

    subnets = None
    if "subnets" in data:
        raw_subnets = _mapping(data["subnets"], "network policy subnets")
        subnets = NetworkPolicySubnets(
            allow=_optional_string_iterable(raw_subnets.get("allow"), "subnet allow"),
            deny=_optional_string_iterable(raw_subnets.get("deny"), "subnet deny"),
        )
    return NetworkPolicyReadback(mode="custom", allowed_domains=tuple(domains), subnets=subnets)


def _parse_normalized_network_policy(data: Mapping[str, Any]) -> NetworkPolicyReadback:
    domains: dict[str, None] = {}
    for domain in _optional_string_iterable(data.get("allowedDomains"), "allowedDomains") or ():
        domains.setdefault(domain, None)

    injection_rules = tuple(
        _parse_injection_rule_summary(raw_rule)
        for raw_rule in _iterable(data.get("injectionRules", ()), "injectionRules")
    )
    for rule in injection_rules:
        domains.setdefault(rule.domain, None)

    forward_rules = tuple(
        _parse_forward_rule_summary(raw_rule)
        for raw_rule in _iterable(
            data.get("forwardRules", data.get("forwardingRules", ())),
            "forwardRules",
        )
    )
    response_rules = tuple(
        _parse_response_rule_summary(raw_rule)
        for raw_rule in _iterable(data.get("responseRules", ()), "responseRules")
    )
    for forward_rule in forward_rules:
        domains.setdefault(forward_rule.domain, None)
    for response_rule in response_rules:
        domains.setdefault(response_rule.domain, None)

    allowed_cidrs = _optional_string_iterable(data.get("allowedCIDRs"), "allowedCIDRs")
    denied_cidrs = _optional_string_iterable(data.get("deniedCIDRs"), "deniedCIDRs")
    subnets = (
        None
        if allowed_cidrs is None and denied_cidrs is None
        else NetworkPolicySubnets(allow=allowed_cidrs, deny=denied_cidrs)
    )
    return NetworkPolicyReadback(
        mode="custom",
        allowed_domains=tuple(domains),
        subnets=subnets,
        injection_rules=injection_rules,
        forward_rules=forward_rules,
        response_rules=response_rules,
    )


def _parse_injection_rule_summary(value: object) -> NetworkPolicyInjectionRuleSummary:
    data = _mapping(value, "injection rule")
    if "headers" in data and "headerNames" in data:
        raise ValueError("injection rule cannot set headers and headerNames")
    if "headerNames" in data:
        names = _string_iterable(data["headerNames"], "headerNames")
    else:
        names = tuple(
            _string(key, "header name")
            for key in _mapping(data.get("headers", {}), "injection rule headers")
        )
    return NetworkPolicyInjectionRuleSummary(
        domain=_string(data.get("domain"), "injection rule domain"),
        header_names=names,
        match_dimensions=_parse_match_dimensions(data.get("matchDimensions")),
    )


def _parse_forward_rule_summary(value: object) -> NetworkPolicyForwardRuleSummary:
    data = _mapping(value, "forward rule")
    return NetworkPolicyForwardRuleSummary(
        domain=_string(data.get("domain"), "forward rule domain"),
        forward_url=_string(
            data.get("forwardURL", data.get("forwardUrl")),
            "forward rule forwardURL",
        ),
        match_dimensions=_parse_match_dimensions(data.get("matchDimensions")),
    )


def _parse_response_rule_summary(value: object) -> NetworkPolicyResponseRuleSummary:
    data = _mapping(value, "response rule")
    status_code = data.get("statusCode")
    if type(status_code) is not int:
        raise TypeError("response rule statusCode must be an integer")
    return NetworkPolicyResponseRuleSummary(
        domain=_string(data.get("domain"), "response rule domain"),
        status_code=status_code,
        match_dimensions=_parse_match_dimensions(data.get("matchDimensions")),
    )


def _parse_match_dimensions(value: object) -> tuple[NetworkPolicyMatchDimension, ...]:
    dimensions = _optional_string_iterable(value, "network policy matchDimensions") or ()
    normalized: list[NetworkPolicyMatchDimension] = []
    for dimension in dimensions:
        python_name = "query" if dimension in {"query", "queryString"} else dimension
        if python_name not in {"path", "method", "query", "headers"}:
            raise ValueError(f"unknown network policy match dimension {dimension!r}")
        normalized.append(cast(NetworkPolicyMatchDimension, python_name))
    if len(normalized) != len(set(normalized)):
        raise ValueError("network policy matchDimensions must not contain duplicates")
    return tuple(normalized)


def _parse_network_policy_rule(value: object) -> NetworkPolicyRule:
    data = _mapping(value, "network policy rule")
    transforms: list[NetworkPolicyTransform] = []
    for raw_transform in _iterable(data.get("transform", ()), "network policy transforms"):
        transform_data = _mapping(raw_transform, "network policy transform")
        if "headers" in transform_data and "headerNames" in transform_data:
            raise ValueError("network policy transform cannot set headers and headerNames")
        headers = _mapping(transform_data.get("headers", {}), "transform headers")
        transforms.append(
            NetworkPolicyTransform(
                headers={
                    _string(key, "header name"): _string(value, "header value")
                    for key, value in headers.items()
                }
            )
        )
    forward_url = data.get("forwardURL", data.get("forwardUrl"))
    response = data.get("response")
    return NetworkPolicyRule(
        transform=transforms,
        match=_parse_optional_request_matcher(data.get("match")),
        forward_url=None if forward_url is None else _string(forward_url, "forwardURL"),
        response=None if response is None else _parse_network_policy_response(response),
    )


def _parse_network_policy_response(value: object) -> NetworkPolicyResponse:
    data = _mapping(value, "network policy response")
    status_code = data.get("statusCode")
    if type(status_code) is not int:
        raise TypeError("network policy response statusCode must be an integer")
    headers = data.get("headers")
    return NetworkPolicyResponse(
        status_code=status_code,
        headers=(
            None
            if headers is None
            else {
                _string(key, "response header name"): _string(value, "response header value")
                for key, value in _mapping(headers, "response headers").items()
            }
        ),
        body=None if "body" not in data else _string(data["body"], "response body"),
        content_type=(
            None
            if "contentType" not in data
            else _string(data["contentType"], "response contentType")
        ),
    )


def _parse_optional_request_matcher(value: object) -> NetworkPolicyRequestMatcher | None:
    if value is None:
        return None
    data = _mapping(value, "request matcher")
    return NetworkPolicyRequestMatcher(
        path=None if "path" not in data else _parse_matcher(data["path"]),
        method=_optional_string_iterable(data.get("method"), "request matcher method"),
        query=_parse_optional_key_value_matchers(
            data.get("queryString", data.get("query")), "request matcher queryString"
        ),
        headers=_parse_optional_key_value_matchers(data.get("headers"), "request matcher headers"),
    )


def _parse_optional_key_value_matchers(
    value: object, name: str
) -> tuple[NetworkPolicyKeyValueMatcher, ...] | None:
    if value is None:
        return None
    return tuple(
        NetworkPolicyKeyValueMatcher(
            key=None if "key" not in data else _parse_matcher(data["key"]),
            value=None if "value" not in data else _parse_matcher(data["value"]),
        )
        for item in _iterable(value, name)
        for data in (_mapping(item, name),)
    )


def _parse_matcher(value: object) -> NetworkPolicyMatcher:
    data = _mapping(value, "network policy matcher")
    variants = [
        (kind, data[key])
        for kind, key in (
            ("exact", "exact"),
            ("starts_with", "startsWith"),
            ("regex", "regex"),
        )
        if key in data
    ]
    if len(variants) != 1:
        raise ValueError(
            "network policy matcher requires exactly one of exact, startsWith, or regex"
        )
    kind, matcher_value = variants[0]
    return NetworkPolicyMatcher(
        cast(Literal["exact", "starts_with", "regex"], kind),
        _string(matcher_value, "network policy matcher value"),
    )


def _mapping(value: object, name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise TypeError(f"{name} must be a mapping")
    return cast(Mapping[str, Any], value)


def _iterable(value: object, name: str) -> Iterable[object]:
    if isinstance(value, (str, bytes, Mapping)) or not isinstance(value, Iterable):
        raise TypeError(f"{name} must be an iterable")
    return cast(Iterable[object], value)


def _string(value: object, name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{name} must be a string")
    return value


def _string_iterable(value: object, name: str) -> tuple[str, ...]:
    return tuple(_string(item, name) for item in _iterable(value, name))


def _optional_string_iterable(value: object, name: str) -> tuple[str, ...] | None:
    return None if value is None else _string_iterable(value, name)


class SnapshotExpiration(SandboxValueModel):
    """Represent a platform-side snapshot lifetime.

    Args:
        value: Lifetime in seconds or as a ``timedelta``. Zero disables
            expiration; nonzero values must be between one day and ten years.

    Raises:
        ValueError: If the lifetime is outside the supported range.
    """

    value: timedelta

    def __init__(self, value: int | float | timedelta) -> None:
        super().__init__(value=value)

    @field_validator("value", mode="before")
    @classmethod
    def _coerce_value(cls, value: object) -> object:
        if isinstance(value, (int, float, timedelta)):
            return coerce_duration(value, SECOND)
        return value

    @field_validator("value")
    @classmethod
    def _validate_value(cls, value: timedelta) -> timedelta:
        if value != _ZERO_DELTA and not (
            _MIN_SNAPSHOT_EXPIRATION <= value <= _MAX_SNAPSHOT_EXPIRATION
        ):
            raise ValueError(
                "Snapshot expiration must be 0 or between one day and ten years inclusive"
            )
        return value


SnapshotExpirationInput: TypeAlias = int | float | timedelta | SnapshotExpiration | None


def _parse_snapshot_expiration(value: object) -> SnapshotExpiration | None:
    match value:
        case None | SnapshotExpiration():
            return value
        case int() | float() | timedelta():
            return SnapshotExpiration(value)
        case _:
            raise TypeError(
                "snapshot expiration must be an int, float, timedelta, SnapshotExpiration, or None"
            )


class _Omitted:
    __slots__ = ()


_OMITTED = _Omitted()


class _WriteFile(SandboxValueModel):
    path: str
    # Strict so bytes-like buffers are kept as-is (no copy) and ``str`` is rejected.
    content: StrictBytes | bytearray | memoryview
    # Validated by ``_validate_file_mode`` so callers keep its TypeError/ValueError.
    mode: SkipValidation[int | None] = None


class DirectoryEntry(SandboxValueModel):
    """Describe one entry returned by a sandbox directory listing.

    Attributes:
        path: Entry name relative to the listed directory, not a full path.
        kind: Filesystem entry type.
    """

    path: str
    kind: Literal["file", "directory", "symlink", "other"]


class SandboxMount(SandboxValueModel):
    """Drive mount returned as part of a sandbox's actual configuration."""

    drive: str
    mode: DriveMountMode
    snapshot: str | None = None


DriveMountInput: TypeAlias = DriveMount | DriveSnapshotHandle | DriveReference
_RemotePathT = TypeVar("_RemotePathT", bound=RemotePath)
DriveMountsInput: TypeAlias = Mapping[_RemotePathT, DriveMountInput]
_RESERVED_DRIVE_MOUNT_PATHS = frozenset({"/run/cell", "/run/vercel/share"})


def _canonicalize_drive_mount_path(path: RemotePath) -> PurePosixPath:
    if not isinstance(path, (str, PurePosixPath)):
        raise TypeError("Drive mount paths must be strings or PurePosixPath instances")
    path = str(path)
    if not path.startswith("/"):
        raise ValueError("Drive mount paths must be absolute")
    if "\x00" in path:
        raise ValueError("Drive mount paths cannot contain NUL characters")

    parts = path.split("/")
    if ".." in parts:
        raise ValueError("Drive mount paths cannot contain '..' components")
    canonical = "/" + "/".join(part for part in parts if part not in {"", "."})
    if canonical == "/":
        raise ValueError("Drive mount paths cannot target the filesystem root")
    if len(canonical) > 256:
        raise ValueError("Drive mount paths cannot exceed 256 characters")
    if canonical in _RESERVED_DRIVE_MOUNT_PATHS:
        raise ValueError(f"Drive mount path {canonical!r} is reserved")
    return PurePosixPath(canonical)


def _serialize_drive_mounts(
    mounts: DriveMountsInput[_RemotePathT] | None,
    *,
    project_id: str,
    region: ResolvedRegion | None,
    failover_regions: tuple[str, ...] | None,
) -> dict[str, JSONObject] | None:
    if mounts is None:
        return None
    mount_entries = tuple(mounts.items())
    if len(mount_entries) > 4:
        raise ValueError("A sandbox can mount at most 4 Drives")

    paths = [_canonicalize_drive_mount_path(path) for path, _ in mount_entries]
    if any(
        left == right or left in right.parents or right in left.parents
        for index, left in enumerate(paths)
        for right in paths[index + 1 :]
    ):
        raise ValueError("Drive mount paths cannot overlap")

    serialized: dict[str, JSONObject] = {}
    seen_mounts: set[tuple[str, str | None]] = set()
    drive_regions: set[str] = set()
    for path, (_, value) in zip(paths, mount_entries, strict=True):
        if isinstance(value, DriveMount):
            mount = value
            drive = mount.drive
            name = drive if isinstance(drive, str) else drive.name
            source_project_id = None if isinstance(drive, str) else drive.project_id
            source_region = None if isinstance(drive, str) else drive.region
        elif isinstance(value, DriveSnapshotHandle):
            mount = DriveMount(value.drive_name, mode="snapshot", snapshot=value.name)
            name = value.drive_name
            source_project_id = value.project_id
            source_region = value.region
        else:
            mount = DriveMount(value)
            drive = mount.drive
            name = drive if isinstance(drive, str) else drive.name
            source_project_id = None if isinstance(drive, str) else drive.project_id
            source_region = None if isinstance(drive, str) else drive.region

        mount_key = (name, mount.snapshot)
        if mount_key in seen_mounts:
            if mount.snapshot is None:
                raise ValueError(f"Drive {name!r} can be mounted only once")
            raise ValueError(f"Drive snapshot {name!r}/{mount.snapshot!r} can be mounted only once")
        seen_mounts.add(mount_key)
        if source_project_id is not None:
            if project_id.startswith("prj_") and source_project_id != project_id:
                raise ValueError(
                    f"Drive {name!r} belongs to project {source_project_id!r}, "
                    f"not sandbox project {project_id!r}"
                )
        if source_region is not None:
            drive_regions.add(source_region)
        serialized[str(path)] = mount.to_api_dict()

    if len(drive_regions) > 1:
        raise ValueError("All mounted Drives must use the same region")
    if region is not None and drive_regions and region != next(iter(drive_regions)):
        drive_region = next(iter(drive_regions))
        raise ValueError(f"Sandbox region {region!r} does not match Drive region {drive_region!r}")
    return serialized


class SandboxStatus(StrEnum):
    """Lifecycle status reported for a sandbox or runtime session."""

    PENDING = "pending"
    RUNNING = "running"
    STOPPING = "stopping"
    STOPPED = "stopped"
    FAILED = "failed"
    ABORTED = "aborted"
    SNAPSHOTTING = "snapshotting"


class SessionStopReason(StrEnum):
    """Why a runtime session stopped.

    This is an open enum: a reason the service adds after this SDK release
    parses as a pseudo-member whose value is the reported string, instead of
    failing. Compare reasons by value, and handle unknown reasons in a
    fallback branch rather than assuming the members below are exhaustive.
    """

    REQUESTED = "requested"
    """The session was stopped through the API."""
    SNAPSHOT = "snapshot"
    """The session was stopped to take a snapshot."""
    TIMEOUT = "timeout"
    """The session reached its execution time limit."""
    EXITED = "exited"
    """The session exited on its own."""
    ERROR = "error"
    """The session failed, failed to boot, or was stopped by the platform."""

    @classmethod
    def _missing_(cls, value: object) -> "SessionStopReason | None":
        if not isinstance(value, str):
            return None
        member = str.__new__(cls, value)
        member._name_ = value
        member._value_ = value
        return member


class CommandStatus(StrEnum):
    """Lifecycle status derived for a sandbox command."""

    RUNNING = "running"
    EXITED = "exited"


class CommandSignal(IntEnum):
    """Signals supported by remote Linux sandbox commands."""

    SIGHUP = 1
    SIGINT = 2
    SIGQUIT = 3
    SIGILL = 4
    SIGTRAP = 5
    SIGABRT = 6
    SIGIOT = 6
    SIGBUS = 7
    SIGFPE = 8
    SIGKILL = 9
    SIGUSR1 = 10
    SIGSEGV = 11
    SIGUSR2 = 12
    SIGPIPE = 13
    SIGALRM = 14
    SIGTERM = 15
    SIGSTKFLT = 16
    SIGCHLD = 17
    SIGCLD = 17
    SIGCONT = 18
    SIGSTOP = 19
    SIGTSTP = 20
    SIGTTIN = 21
    SIGTTOU = 22
    SIGURG = 23
    SIGXCPU = 24
    SIGXFSZ = 25
    SIGVTALRM = 26
    SIGPROF = 27
    SIGWINCH = 28
    SIGIO = 29
    SIGPOLL = 29
    SIGPWR = 30
    SIGSYS = 31


class CompletedCommand(SandboxValueModel):
    """The captured result of one completed remote command.

    Captured output is bytes, or ``None`` for streams that were not captured.
    It is currently re-encoded from the service's UTF-8 text and cannot
    recover bytes already lost by the service.
    """

    id: str
    name: str
    args: tuple[str, ...]
    cwd: str
    session_id: str
    started_at: int
    returncode: int
    stdout: bytes | None
    stderr: bytes | None

    def check_returncode(self) -> None:
        """Raise an error when the process exited unsuccessfully.

        Raises:
            subprocess.CalledProcessError: If ``returncode`` is nonzero.
        """
        if self.returncode:
            raise CalledProcessError(
                self.returncode,
                list(self.args),
                output=self.stdout,
                stderr=self.stderr,
            )


class _InputModel(BaseModel):
    model_config = ConfigDict(
        arbitrary_types_allowed=True,
        extra="forbid",
        populate_by_name=True,
        serialize_by_alias=True,
    )

    def to_api_dict(self, *, exclude: set[str] | None = None) -> JSONObject:
        """Serialize this input model using Sandbox API field names."""
        return cast(
            JSONObject,
            self.model_dump(by_alias=True, exclude_none=True, exclude=exclude or set()),
        )


class _PrivateInputModel(_InputModel):
    """Allow private JSON fields on structured request objects, but not query filters."""

    model_config = ConfigDict(extra="allow")
    __pydantic_extra__: dict[str, JSONValue] = Field(init=False)

    @model_validator(mode="after")
    def _validate_private_fields(self) -> Self:
        for name in self.__pydantic_extra__:
            if not name.startswith("__"):
                raise ValueError(f"Unexpected field {name!r}")
        return self

    @model_serializer(mode="wrap")
    def _serialize_private_fields(self, handler: Any) -> JSONObject:
        data: JSONObject = handler(self)
        if self.__pydantic_extra__:
            private = {key: data.pop(key) for key in self.__pydantic_extra__ if key in data}
            data.update(_private_fields(private))
        return data


class GitSource(_PrivateInputModel):
    """Configure a Git repository as sandbox source.

    ``username`` and ``password`` may be used for repositories that require
    HTTP basic authentication.
    """

    type: Literal["git"] = "git"
    url: str
    depth: int | None = None
    revision: str | None = None
    username: str | None = None
    password: str | None = None


class TarballSource(_PrivateInputModel):
    """Configure a remotely accessible tarball as sandbox source."""

    type: Literal["tarball"] = "tarball"
    url: str


class SnapshotSource(_PrivateInputModel):
    """Configure an existing snapshot as sandbox source."""

    type: Literal["snapshot"] = "snapshot"
    snapshot_id: str = Field(serialization_alias="snapshotId")


SandboxSource: TypeAlias = GitSource | TarballSource | SnapshotSource


class SandboxResources(_PrivateInputModel):
    """Configure CPU and memory requested for a sandbox."""

    vcpus: int | None = None
    memory: int | None = None


class SandboxArchitecture(StrEnum):
    """CPU architecture a sandbox runs on."""

    AMD64 = "amd64"
    ARM64 = "arm64"


def validate_architecture(
    architecture: SandboxArchitecture | None, source: SandboxSource | None
) -> SandboxArchitecture | None:
    """Reject an architecture for a snapshot source, which already has one."""
    if architecture is not None and isinstance(source, SnapshotSource):
        raise ValueError("architecture cannot be combined with a snapshot source")
    return architecture


SandboxGitHubCredentialAction: TypeAlias = Literal[
    "git:read",
    "git:write",
    "git:write-workflows",
    "git:force-push",
    "github:pull-request:create",
    "github:pull-request:get",
    "github:pull-request:update",
    "github:pull-request:comment",
    "github:issues:read",
    "github:issues:create",
    "github:issues:update",
    "github:issues:comment",
    "github:labels:read",
    "github:labels:write",
    "github:ci-status:read",
    "github:repository:read",
    "github:repository-permissions:read",
]

SANDBOX_GITHUB_CREDENTIAL_ACTIONS: Final[tuple[SandboxGitHubCredentialAction, ...]] = get_args(
    SandboxGitHubCredentialAction
)


class SandboxGitHubCredential(_InputModel):
    """Grant Git or GitHub API actions on specific repositories.

    Omit ``repositories`` to use the HTTPS GitHub repository in ``source``.

    ``SANDBOX_GITHUB_CREDENTIAL_ACTIONS`` lists every supported action.

    The Git actions build on each other. ``git:write`` lets the sandbox push,
    but not change GitHub Actions workflow files (``.github/workflows``) and
    not force-push. Those need ``git:write-workflows`` and ``git:force-push``,
    each of which includes ``git:write``. Every write action includes
    ``git:read``.
    """

    repositories: list[str] | None = None
    actions: list[SandboxGitHubCredentialAction]
    act_as: str | None = Field(
        default=None,
        serialization_alias="actAs",
        description="Optional GitHub account: a numeric ID string or an @username.",
    )


class SandboxManagedCredentials(_PrivateInputModel):
    """Configure Vercel-managed credential providers for a sandbox."""

    ai_gateway: Literal[True] | None = Field(
        default=None,
        serialization_alias="aiGateway",
        description="Authenticate AI Gateway requests for teams with this provider enabled.",
    )
    npm: Literal[True] | None = Field(
        default=None,
        description=(
            "Allow the sandbox to install private packages using the team's npm credentials."
        ),
    )
    github: list[SandboxGitHubCredential] | None = Field(
        default=None, description="Experimental managed GitHub grants."
    )


class SnapshotRetention(_PrivateInputModel):
    """Configure automatic snapshot retention.

    Attributes:
        count: Maximum number of retained snapshots, between 1 and 100.
        expiration: Lifetime applied to retained snapshots.
        delete_evicted: Whether snapshots removed from the retention window are
            deleted from the project.
    """

    count: int
    expiration: SnapshotExpirationInput = None
    delete_evicted: bool = Field(default=True, alias="deleteEvicted")

    @field_validator("expiration", mode="before")
    @classmethod
    def _coerce_expiration(cls, value: object) -> SnapshotExpiration | None:
        if isinstance(value, Mapping):
            return SnapshotExpiration.model_validate(value)
        return _parse_snapshot_expiration(value)

    def to_api_dict(self, *, exclude: set[str] | None = None) -> JSONObject:
        """Serialize the retention policy for the Sandbox API."""
        data = super().to_api_dict(exclude=exclude)
        expiration = _parse_snapshot_expiration(self.expiration)
        if expiration is not None:
            data["expiration"] = to_ms_int(expiration.value)
        return data


SnapshotRetentionUpdate: TypeAlias = SnapshotRetention | None | _Omitted
NetworkIdUpdate: TypeAlias = str | None | _Omitted


class TagFilter(_InputModel):
    """Filter sandbox queries by an exact tag key and value."""

    key: str
    value: str

    def to_query_value(self) -> str:
        """Serialize the filter for use as an API query parameter."""
        return f"{self.key}:{self.value}"


class SandboxQueryByCreatedAt(_InputModel):
    """Order sandbox results by creation time, optionally filtering by tag."""

    sort_order: Literal["asc", "desc"] = "desc"
    tag: TagFilter | None = None


class SandboxQueryByName(_InputModel):
    """Order sandbox results by name with optional prefix and tag filters."""

    sort_order: Literal["asc", "desc"] = "desc"
    name_prefix: str | None = None
    tag: TagFilter | None = None


class SandboxQueryByStatusUpdatedAt(_InputModel):
    """Order sandbox results by their latest status update time."""

    sort_order: Literal["asc", "desc"] = "desc"


class SandboxQueryByCurrentSnapshotId(_InputModel):
    """Order sandbox results by their current snapshot identifier."""

    sort_order: Literal["asc", "desc"] = "desc"


SandboxQuery: TypeAlias = (
    SandboxQueryByCreatedAt
    | SandboxQueryByName
    | SandboxQueryByStatusUpdatedAt
    | SandboxQueryByCurrentSnapshotId
)


class ProcessLogStream(StrEnum):
    """Output stream represented by a process log event."""

    STDOUT = "stdout"
    STDERR = "stderr"


# Sandbox 1.0 exposed these with `_InputModel.to_api_dict`. They extend the
# `vercel.drives` types, which leave serialization to their API client, so that
# either package's queries work with either package's `query_drives`.
class DriveQueryByCreatedAt(drives.DriveQueryByCreatedAt, _InputModel):
    """Drive listing ordered by creation time."""


class DriveQueryByUpdatedAt(drives.DriveQueryByUpdatedAt, _InputModel):
    """Drive listing ordered by update time."""


class DriveQueryByName(drives.DriveQueryByName, _InputModel):
    """Drive listing ordered by name."""


DriveQuery: TypeAlias = DriveQueryByCreatedAt | DriveQueryByUpdatedAt | DriveQueryByName


class ProcessLog(BaseModel):
    """One byte-oriented process output event, independent of the wire format."""

    data: StrictBytes
    stream: ProcessLogStream


# Compatibility aliases for the former public process names.
CompletedProcess = CompletedCommand
ProcessStatus = CommandStatus
ProcessSignal = CommandSignal
