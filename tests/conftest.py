"""Shared fixtures for bus tests."""

from __future__ import annotations

import secrets

import pytest
from fastapi.testclient import TestClient

from bus.db import BusDB
from bus.server import BusServer, create_app

# Per-run throwaway bus token for the lifecycle routes (bus/auth.py).
TEST_BUS_TOKEN = secrets.token_urlsafe(16)
BUS_AUTH = {"Authorization": f"Bearer {TEST_BUS_TOKEN}"}


def agent_auth(client: TestClient, agent_id: str) -> dict[str, str]:
    credentials = client.app.state.bus.origin_tokens
    credentials.agent_directory.mkdir(parents=True, exist_ok=True)
    token = credentials.agent_token(agent_id)
    assert token
    return {"Authorization": f"Bearer {token}"}


class AgentTestClient(TestClient):
    """Existing registry tests exercise successful, authenticated HTTP agent calls."""

    def __init__(self, app, *, headers=None, **kwargs):
        super().__init__(app, **kwargs)
        self.http_headers = headers

    def request(self, method, url, **kwargs):
        if kwargs.get("headers") is None:
            if method.upper() == "POST" and url in ("/v1/register", "/v1/heartbeat", "/v1/deregister"):
                kwargs["headers"] = agent_auth(self, kwargs["json"]["id"])
            elif self.http_headers is not None:
                kwargs["headers"] = self.http_headers
        return super().request(method, url, **kwargs)


@pytest.fixture(autouse=True)
def _isolated_origin_directory(tmp_path, monkeypatch):
    monkeypatch.setattr("bus.server.DEFAULT_ORIGIN_TOKEN_DIR", tmp_path / "origin-tokens")
    monkeypatch.delenv("KHONLIANG_BUS_ORIGIN_TOKEN_FILE", raising=False)
    monkeypatch.setattr("bus.mcp_adapter.DEFAULT_ORIGIN_TOKEN_DIR", tmp_path / "origin-tokens")


@pytest.fixture
def db(tmp_path):
    return BusDB(str(tmp_path / "test-bus.db"))


@pytest.fixture
def bus(db):
    return BusServer(db, config={"bus_url": "http://localhost:9999"})


@pytest.fixture
def client(tmp_path):
    app = create_app(db_path=str(tmp_path / "test-bus.db"), bus_token=TEST_BUS_TOKEN)
    return AgentTestClient(app, headers=BUS_AUTH)


def install_test_agent(client: TestClient, agent_id: str = "test-agent") -> dict:
    """Helper: install a test agent."""
    return client.post("/v1/install", json={
        "agent_type": "test",
        "id": agent_id,
        "command": "python",
        "args": ["-m", "test.agent"],
        "cwd": "/tmp",
        "config": "/tmp/config.yaml",
    }).json()


def register_test_agent(
    client: TestClient,
    agent_id: str = "test-agent",
    callback: str = "http://localhost:9999",
    skills: list[dict] | None = None,
    collaborations: list[dict] | None = None,
) -> dict:
    """Helper: register a test agent with skills."""
    return client.post("/v1/register", headers=agent_auth(client, agent_id), json={
        "id": agent_id,
        "callback": callback,
        "pid": 12345,
        "version": "0.1.0",
        "skills": skills or [
            {"name": "do_thing", "description": "does a thing", "parameters": {"x": {"type": "string"}}},
            {"name": "do_other", "description": "does another thing", "parameters": {}},
        ],
        "collaborations": collaborations or [],
    }).json()
