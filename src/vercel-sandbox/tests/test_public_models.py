"""Validation and serialization behavior introduced by Sandbox models."""

import json
from datetime import timedelta

import pytest
from pydantic import ValidationError

from vercel import drives, sandbox


def test_command_types_preserve_process_import_compatibility() -> None:
    from vercel.sandbox import sync

    for module, pairs in (
        (
            sandbox,
            (
                ("Command", "Process"),
                ("CompletedCommand", "CompletedProcess"),
                ("CommandStatus", "ProcessStatus"),
                ("CommandSignal", "ProcessSignal"),
                ("CommandStdin", "ProcessStdin"),
            ),
        ),
        (
            sync,
            (
                ("SyncCommand", "SyncProcess"),
                ("CompletedCommand", "CompletedProcess"),
                ("CommandStatus", "ProcessStatus"),
                ("CommandSignal", "ProcessSignal"),
                ("SyncCommandStdin", "SyncProcessStdin"),
            ),
        ),
    ):
        for canonical, legacy in pairs:
            cls = getattr(module, canonical)
            assert cls.__name__ == canonical
            assert cls is getattr(module, legacy)
            assert canonical in module.__all__
            assert legacy in module.__all__

    result = sandbox.CompletedCommand(
        id="cmd_test",
        name="echo",
        args=("echo", "hello"),
        cwd="/vercel/sandbox",
        session_id="sbx_test",
        started_at=1,
        returncode=0,
        stdout=b"hello\n",
        stderr=b"",
    )
    assert isinstance(result, sandbox.CompletedProcess)
    assert sync.CompletedCommand is sandbox.CompletedCommand
    assert sandbox.CompletedProcess.model_validate_json(result.model_dump_json()) == result
    assert sandbox.CompletedCommand.model_json_schema()["title"] == "CompletedCommand"
    assert sandbox.CommandStatus.RUNNING.value == "running"
    assert sandbox.CommandSignal.SIGTERM == 15
    assert sync.CommandStatus is sandbox.CommandStatus
    assert sync.CommandSignal is sandbox.CommandSignal


def test_network_policy_validates_and_roundtrips_nested_data() -> None:
    data = {
        "mode": "custom",
        "allow": {
            "api.example.com": [
                {
                    "match": {"path": {"kind": "starts_with", "value": "/api"}},
                    "transform": [{"headers": {"X-Token": "secret"}}],
                }
            ]
        },
    }
    policy = sandbox.NetworkPolicy.model_validate(data)
    assert policy.allow["api.example.com"][0].match == sandbox.NetworkPolicyRequestMatcher(
        path=sandbox.NetworkPolicyMatcher.starts_with("/api")
    )
    assert json.loads(policy.model_dump_json(exclude_none=True)) == data
    assert sandbox.NetworkPolicy.model_validate_json(policy.model_dump_json()) == policy


def test_managed_gateway_credentials() -> None:
    assert sandbox.SandboxManagedCredentials(ai_gateway=True).to_api_dict() == {"aiGateway": True}
    with pytest.raises(ValidationError):
        sandbox.SandboxManagedCredentials.model_validate({"ai_gateway": False})


def test_managed_credentials_require_an_enabled_provider() -> None:
    credentials = sandbox.SandboxManagedCredentials(npm=True)

    assert credentials.to_api_dict() == {"npm": True}
    assert "private packages" in credentials.model_json_schema()["properties"]["npm"]["description"]
    assert sandbox.sync.SandboxManagedCredentials is sandbox.SandboxManagedCredentials
    with pytest.raises(ValidationError):
        sandbox.SandboxManagedCredentials.model_validate({"npm": False})


def test_managed_github_grants() -> None:
    assert sandbox.sync.SandboxGitHubCredential is sandbox.SandboxGitHubCredential
    grants = sandbox.SandboxManagedCredentials(
        github=[
            sandbox.SandboxGitHubCredential(
                repositories=["acme/web", "acme/api"], actions=["git:read"]
            ),
            sandbox.SandboxGitHubCredential(
                repositories=["acme/docs"], actions=["github:issues:read"], act_as="42"
            ),
        ]
    )
    assert grants.to_api_dict() == {
        "github": [
            {"repositories": ["acme/web", "acme/api"], "actions": ["git:read"]},
            {"repositories": ["acme/docs"], "actions": ["github:issues:read"], "actAs": "42"},
        ]
    }
    with pytest.raises(ValidationError):
        sandbox.SandboxGitHubCredential.model_validate(
            {"repositories": ["acme/web"], "actions": ["unknown"]}
        )


def test_github_credentials_preserve_omission_and_empty_lists() -> None:
    inferred = sandbox.SandboxGitHubCredential(actions=["git:read"])
    explicit = sandbox.SandboxGitHubCredential(actions=["git:read"], repositories=[])
    assert inferred.to_api_dict() == {"actions": ["git:read"]}
    assert explicit.to_api_dict() == {"actions": ["git:read"], "repositories": []}
    assert sandbox.SandboxManagedCredentials(github=[]).to_api_dict() == {"github": []}


def test_github_credential_actions_lists_every_supported_action() -> None:
    actions = sandbox.SANDBOX_GITHUB_CREDENTIAL_ACTIONS
    assert sandbox.sync.SANDBOX_GITHUB_CREDENTIAL_ACTIONS is actions
    assert "SANDBOX_GITHUB_CREDENTIAL_ACTIONS" in sandbox.__all__
    assert "SANDBOX_GITHUB_CREDENTIAL_ACTIONS" in sandbox.sync.__all__

    grant = sandbox.SandboxGitHubCredential(repositories=["acme/web"], actions=list(actions))
    assert grant.to_api_dict() == {
        "repositories": ["acme/web"],
        "actions": [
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
        ],
    }


def test_snapshot_retention_roundtrip_preserves_api_payload() -> None:
    retention = sandbox.SnapshotRetention(
        count=3, expiration=sandbox.SnapshotExpiration(timedelta(days=2))
    )
    restored = sandbox.SnapshotRetention.model_validate_json(retention.model_dump_json())
    assert restored == retention
    assert restored.to_api_dict() == {
        "count": 3,
        "expiration": 172800000,
        "deleteEvicted": True,
    }


@pytest.mark.parametrize(
    ("query", "api_dict"),
    [
        (sandbox.DriveQueryByCreatedAt(), {"sort_order": "desc"}),
        (sandbox.DriveQueryByUpdatedAt(sort_order="asc"), {"sort_order": "asc"}),
        (
            sandbox.DriveQueryByName(name_prefix="cache"),
            {"sort_order": "desc", "name_prefix": "cache"},
        ),
    ],
)
def test_drive_queries_keep_their_sandbox_api_and_work_with_vercel_drives(
    query: sandbox.DriveQuery, api_dict: dict[str, str]
) -> None:
    assert query.to_api_dict() == api_dict
    assert query.to_api_dict(exclude={"sort_order"}) == {
        k: v for k, v in api_dict.items() if k != "sort_order"
    }
    assert isinstance(
        query, drives.DriveQueryByCreatedAt | drives.DriveQueryByUpdatedAt | drives.DriveQueryByName
    )


def test_private_input_fields_preserve_aliases_and_override_public_values() -> None:
    source = sandbox.SnapshotSource.model_validate(
        {"snapshot_id": "original", "__snapshotId": "override", "__options": [{"__florb": "blip"}]}
    )
    assert source.to_api_dict() == {
        "type": "snapshot",
        "snapshotId": "override",
        "options": [{"florb": "blip"}],
    }
    with pytest.raises(ValueError, match="vcpu"):
        sandbox.SandboxResources.model_validate({"vcpu": 4})
