"""Bus-token auth on the agent lifecycle routes (bug_khonliang-bus_bd5d7d30)."""

from __future__ import annotations

import json
import os
import secrets

import pytest
from fastapi.testclient import TestClient

from bus.auth import (
    TOKEN_FILE_ENV,
    bearer_matches,
    load_or_create_server_token,
    read_client_token,
    resolve_token_path,
)
from bus.server import create_app
from tests.conftest import BUS_AUTH, TEST_BUS_TOKEN

INSTALL_BODY = {
    "agent_type": "test",
    "id": "auth-agent",
    "command": "python",
    "args": ["-m", "test.agent"],
    "cwd": "/tmp",
    "config": "/tmp/config.yaml",
}

# (method, path, json body) for every mutating lifecycle route.
MUTATING_ROUTES = [
    ("POST", "/v1/install", INSTALL_BODY),
    ("DELETE", "/v1/install/auth-agent", None),
    ("POST", "/v1/install/auth-ghost/start", None),
    ("POST", "/v1/install/auth-ghost/stop", None),
    ("POST", "/v1/install/auth-ghost/restart", None),
]


@pytest.fixture
def app(tmp_path):
    return create_app(db_path=str(tmp_path / "auth.db"), bus_token=TEST_BUS_TOKEN)


@pytest.mark.parametrize("method,path,body", MUTATING_ROUTES)
@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"Authorization": "Bearer wrong-token"},
        {"Authorization": f"Basic {TEST_BUS_TOKEN}"},
        {"Authorization": f"Bearer {TEST_BUS_TOKEN}x"},
        {"Authorization": "Bearer"},
    ],
    ids=["missing", "wrong", "wrong-scheme", "token-prefix", "empty"],
)
def test_mutating_routes_reject_without_valid_token(app, method, path, body, headers):
    r = TestClient(app).request(method, path, json=body, headers=headers)
    assert r.status_code == 401
    assert r.headers["www-authenticate"] == "Bearer"


def test_rejected_install_has_no_side_effect(app):
    anon = TestClient(app)
    assert anon.post("/v1/install", json=INSTALL_BODY).status_code == 401
    assert anon.get("/v1/install").json() == []


def test_rejected_uninstall_keeps_install(app):
    authed = TestClient(app, headers=BUS_AUTH)
    authed.post("/v1/install", json=INSTALL_BODY)
    assert TestClient(app).delete("/v1/install/auth-agent").status_code == 401
    assert [a["id"] for a in authed.get("/v1/install").json()] == ["auth-agent"]


def test_authenticated_lifecycle_round_trip(app):
    c = TestClient(app, headers=BUS_AUTH)
    r = c.post("/v1/install", json=INSTALL_BODY)
    assert r.status_code == 200 and r.json()["status"] == "installed"
    # Uninstalled ids reach the handler, proving the token was accepted.
    for op in ("start", "stop", "restart"):
        r = c.post(f"/v1/install/auth-ghost/{op}")
        assert r.status_code == 200, op
    assert c.post("/v1/install/auth-ghost/start").json() == {
        "id": "auth-ghost", "error": "not installed",
    }
    r = c.delete("/v1/install/auth-agent")
    assert r.status_code == 200 and r.json()["status"] == "uninstalled"


def test_mcp_control_token_cannot_change_installed_commands(tmp_path):
    app = create_app(db_path=str(tmp_path / "control.db"), bus_token=TEST_BUS_TOKEN,
                     control_token="test-control")
    deploy = TestClient(app, headers=BUS_AUTH)
    mcp = TestClient(app, headers={"Authorization": "Bearer test-control"})

    assert mcp.post("/v1/install", json=INSTALL_BODY).status_code == 401
    command = str(tmp_path / "missing-command")
    assert deploy.post("/v1/install", json={**INSTALL_BODY, "command": command}).status_code == 200
    assert mcp.delete("/v1/install/auth-agent").status_code == 401
    assert [agent["id"] for agent in mcp.get("/v1/install").json()] == ["auth-agent"]
    for op in ("start", "stop", "restart"):
        assert mcp.post(f"/v1/install/auth-ghost/{op}").status_code == 404
        response = mcp.post(f"/v1/install/auth-agent/{op}")
        assert response.status_code == 200
        if op == "stop":
            assert response.json()["status"] == "stopped"
        else:
            assert command in response.json()["error"]


def test_bearer_scheme_is_case_insensitive(app):
    c = TestClient(app)
    r = c.post("/v1/install", json=INSTALL_BODY,
               headers={"Authorization": f"bearer {TEST_BUS_TOKEN}"})
    assert r.status_code == 200


@pytest.mark.parametrize("method,path,body", MUTATING_ROUTES)
@pytest.mark.parametrize("token", [None, ""], ids=["none", "empty"])
@pytest.mark.parametrize(
    "headers", [BUS_AUTH, {"Authorization": "Bearer "}], ids=["test-token", "empty-bearer"]
)
def test_app_without_token_fails_closed(tmp_path, method, path, body, token, headers):
    app = create_app(db_path=str(tmp_path / "no-token.db"), bus_token=token)
    r = TestClient(app).request(method, path, json=body, headers=headers)
    assert r.status_code == 503


def test_list_installed_stays_open_for_readiness_probe(app):
    """khonliang-deploy's wait_for_bus_ready polls GET /v1/install unauthenticated."""
    assert TestClient(app).get("/v1/install").status_code == 200


# -- existing callers' request shapes, with the token they will send --------

def test_deploy_request_shapes(app):
    """khonliang-deploy execute.register_bus_install / start_bus_agent and
    cli._bus_restart: urllib POSTs (JSON body; empty body; b"" body)."""
    c = TestClient(app)
    r = c.post("/v1/install", content=json.dumps(INSTALL_BODY).encode(),
               headers={**BUS_AUTH, "Content-Type": "application/json"})
    assert r.status_code == 200 and "error" not in r.json()
    # Uninstalled id: reaches the handler without spawning anything.
    r = c.post("/v1/install/auth-ghost/start", headers=BUS_AUTH)
    assert r.status_code == 200 and r.json()["error"] == "not installed"
    r = c.post("/v1/install/auth-ghost/restart", content=b"", headers=BUS_AUTH)
    assert r.status_code == 200
    # Same calls without the token: deploy surfaces "HTTP 401".
    assert c.post("/v1/install/auth-ghost/restart", content=b"").status_code == 401


def test_bus_lib_install_uninstall_shapes(app):
    """bus-lib BaseAgent._do_install / _do_uninstall: httpx POST json, DELETE."""
    c = TestClient(app)
    body = {**INSTALL_BODY, "args": ["-m", "khonliang_test"], "config": ""}
    r = c.post("/v1/install", json=body, headers=BUS_AUTH)
    r.raise_for_status()
    r = c.request("DELETE", "/v1/install/auth-agent", headers=BUS_AUTH)
    r.raise_for_status()
    assert r.json()["status"] == "uninstalled"


# -- token file ---------------------------------------------------------------

def test_server_token_created_0600_and_stable(tmp_path):
    path = tmp_path / "sub" / "bus.token"
    token = load_or_create_server_token(path)
    assert len(token) >= 32
    assert os.stat(path).st_mode & 0o777 == 0o600
    assert load_or_create_server_token(path) == token


def test_server_token_reuses_existing_file(tmp_path):
    path = tmp_path / "bus.token"
    path.write_text("  preset-token\n")
    path.chmod(0o600)
    assert load_or_create_server_token(path) == "preset-token"


def test_server_token_refuses_group_readable(tmp_path):
    path = tmp_path / "bus.token"
    path.write_text(secrets.token_urlsafe(16))
    path.chmod(0o640)
    with pytest.raises(SystemExit, match="group/other"):
        load_or_create_server_token(path)


def test_server_token_refuses_empty(tmp_path):
    path = tmp_path / "bus.token"
    path.write_text("\n")
    path.chmod(0o600)
    with pytest.raises(SystemExit, match="empty"):
        load_or_create_server_token(path)


@pytest.mark.parametrize("data", [b"two\nlines", b"invalid-\xff", "valid-utf8-é".encode("utf-8")])
def test_server_token_refuses_non_ascii_or_multiword(tmp_path, data):
    path = tmp_path / "bus.token"
    path.write_bytes(data)
    path.chmod(0o600)
    with pytest.raises(SystemExit, match="printable-ASCII"):
        load_or_create_server_token(path)


def test_server_token_refuses_fifo_without_hanging(tmp_path):
    path = tmp_path / "bus.token"
    os.mkfifo(path, 0o600)
    with pytest.raises(SystemExit, match="not a regular file"):
        load_or_create_server_token(path)


def test_server_token_creation_leaves_no_temp_files(tmp_path):
    load_or_create_server_token(tmp_path / "bus.token")
    assert [p.name for p in tmp_path.iterdir()] == ["bus.token"]


def test_server_token_refuses_symlink(tmp_path):
    target = tmp_path / "real.token"
    target.write_text(secrets.token_urlsafe(16))
    target.chmod(0o600)
    link = tmp_path / "bus.token"
    link.symlink_to(target)
    with pytest.raises(SystemExit, match="cannot open"):
        load_or_create_server_token(link)


def test_token_path_resolution(tmp_path, monkeypatch):
    monkeypatch.delenv(TOKEN_FILE_ENV, raising=False)
    assert resolve_token_path().name == "bus.token"
    monkeypatch.setenv(TOKEN_FILE_ENV, str(tmp_path / "env.token"))
    assert resolve_token_path() == tmp_path / "env.token"
    assert resolve_token_path(str(tmp_path / "cli.token")) == tmp_path / "cli.token"


def test_client_token_from_env_file(tmp_path, monkeypatch):
    path = tmp_path / "bus.token"
    path.write_text(f"{TEST_BUS_TOKEN}\n")
    monkeypatch.setenv(TOKEN_FILE_ENV, str(path))
    assert read_client_token() == TEST_BUS_TOKEN


def test_client_token_absent_default_is_none(tmp_path, monkeypatch):
    monkeypatch.delenv(TOKEN_FILE_ENV, raising=False)
    monkeypatch.setattr("bus.auth.DEFAULT_TOKEN_PATH", tmp_path / "missing.token")
    assert read_client_token() is None


@pytest.mark.parametrize("data", [b"secret part\r\ninjected", b"secret-\xff", "secret-é".encode("utf-8")])
def test_client_token_rejects_malformed_without_echo(tmp_path, monkeypatch, data):
    path = tmp_path / "bus.token"
    path.write_bytes(data)
    monkeypatch.setenv(TOKEN_FILE_ENV, str(path))
    with pytest.raises(ValueError, match="printable-ASCII") as exc:
        read_client_token()
    assert "secret" not in str(exc.value)


def test_client_token_configured_but_empty_raises(tmp_path, monkeypatch):
    path = tmp_path / "bus.token"
    path.write_text("\n")
    monkeypatch.setenv(TOKEN_FILE_ENV, str(path))
    with pytest.raises(OSError, match="empty"):
        read_client_token()


def test_client_token_configured_but_unreadable_raises(tmp_path, monkeypatch):
    monkeypatch.setenv(TOKEN_FILE_ENV, str(tmp_path / "missing.token"))
    with pytest.raises(OSError):
        read_client_token()
    monkeypatch.delenv(TOKEN_FILE_ENV)
    with pytest.raises(OSError):
        read_client_token(str(tmp_path / "missing.token"))


def test_bearer_matches():
    assert bearer_matches(f"Bearer {TEST_BUS_TOKEN}", TEST_BUS_TOKEN)
    assert not bearer_matches(None, TEST_BUS_TOKEN)
    assert not bearer_matches(TEST_BUS_TOKEN, TEST_BUS_TOKEN)
    assert not bearer_matches("Bearer ", "")
    assert not bearer_matches("Bearer", None)
