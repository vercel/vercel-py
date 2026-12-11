import pytest

from vercel.oidc import Credentials, get_credentials

pytestmark = pytest.mark.usefixtures("mock_env_clear")


@pytest.mark.parametrize(
    ("org", "team", "expected"),
    [("org", None, "org"), (None, "team", "team"), ("org", "team", "org")],
)
def test_environment_scope(
    monkeypatch: pytest.MonkeyPatch, org: str | None, team: str | None, expected: str
) -> None:
    monkeypatch.setenv("VERCEL_TOKEN", "env-token")
    monkeypatch.setenv("VERCEL_PROJECT_ID", "project")
    if org:
        monkeypatch.setenv("VERCEL_ORG_ID", org)
    if team:
        monkeypatch.setenv("VERCEL_TEAM_ID", team)
    assert get_credentials() == Credentials("env-token", "project", expected)
    assert get_credentials(team_id="explicit").team_id == "explicit"


def test_explicit_then_oidc_before_environment_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("VERCEL_TOKEN", "env-token")
    monkeypatch.setenv("VERCEL_ORG_ID", "org")
    monkeypatch.setenv("VERCEL_TEAM_ID", "team")
    monkeypatch.setenv("VERCEL_PROJECT_ID", "project")
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", "oidc")
    explicit = get_credentials(token="explicit", project_id="p", team_id="t")
    assert explicit == Credentials("explicit", "p", "t")
    assert get_credentials() == Credentials("oidc", "project", "team")


def test_missing_scope_hint(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("VERCEL_TOKEN", "env-token")
    monkeypatch.setenv("VERCEL_PROJECT_ID", "project")
    with pytest.raises(RuntimeError, match=r"VERCEL_ORG_ID \(or VERCEL_TEAM_ID\)"):
        get_credentials()
