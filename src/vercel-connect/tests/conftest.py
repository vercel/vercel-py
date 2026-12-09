"""Shared fixtures for standalone Connect tests."""

import pytest

from vercel.connect import ConnectServiceOptions

pytest_plugins = ["vendor.respx.plugin"]

TEST_BASE_URL = "https://connect.test"
TEST_OIDC_TOKEN = "oidc-token"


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
        "VERCEL_ENV",
        "VERCEL_TARGET_ENV",
        "VERCEL_CONNECT_INTERACTIVE_AUTH_MODE",
    ):
        monkeypatch.delenv(name, raising=False)


def session_options(
    *,
    base_url: str = TEST_BASE_URL,
    token: str = TEST_OIDC_TOKEN,
    **kwargs: object,
) -> list[ConnectServiceOptions]:
    """Build Connect service options wired to a test base URL and fake identity."""

    async def credentials_factory() -> str:
        return token

    return [
        ConnectServiceOptions(
            base_url=base_url,
            credentials_factory=credentials_factory,
            **kwargs,  # type: ignore[arg-type]
        )
    ]
