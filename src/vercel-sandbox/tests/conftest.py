"""Shared fixtures for standalone Sandbox tests."""

import pytest

pytest_plugins = ["vendor.respx.plugin"]


@pytest.fixture
def mock_env_clear(monkeypatch: pytest.MonkeyPatch) -> None:
    """Prevent tests from resolving credentials from the developer environment."""
    for name in (
        "VERCEL_TOKEN",
        "VERCEL_TEAM_ID",
        "VERCEL_PROJECT_ID",
        "VERCEL_OIDC_TOKEN",
        "VERCEL_OIDC_TOKEN_FILE",
        "VERCEL_OIDC_TOKEN_HEADER",
        "VERCEL_REGION",
    ):
        monkeypatch.delenv(name, raising=False)
