from __future__ import annotations

import hashlib
import json
import sqlite3
import stat
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient

from bus.db import BusDB
from bus.mcp_adapter import BusMCPAdapter
from bus.origin_tokens import CLIENT_ORIGINS, CLIENT_VERIFIERS, OriginTokens, _provision
from bus.server import BusServer, _pid_argv, create_app
from tests.conftest import BUS_AUTH, TEST_BUS_TOKEN


def _bearer(token):
    return {"Authorization": f"Bearer {token}"}


def _request(client, *, agent_id="sink", headers=None, **fields):
    response = client.post(
        "/v1/request", json={"agent_id": agent_id, "operation": "echo", **fields}, headers=headers,
    )
    assert response.status_code == 200
    return response.json()


@pytest.fixture
def origin_bus(tmp_path, monkeypatch):
    db = BusDB(str(tmp_path / "bus.db"))
    for agent_id in ("worker", "other"):
        db.install_agent(agent_id, "test", "unused", [], str(tmp_path), "")
    monkeypatch.setattr(BusServer, "autostart_installed_agents", lambda self: None)
    directory = tmp_path / "request-origin"
    clients = directory / "clients"
    clients.mkdir(parents=True)
    digests = {}
    for origin in CLIENT_ORIGINS:
        token = f"test-{origin}-credential"
        (clients / f"{origin}.token").write_text(token + "\n")
        digests[origin] = hashlib.sha256(token.encode()).hexdigest()
    (clients / CLIENT_VERIFIERS).write_text(json.dumps(digests))
    app = create_app(db.db_path, config={"origin_token_dir": directory}, bus_token=TEST_BUS_TOKEN)
    original_post = httpx.AsyncClient.post

    async def post(self, url, **kwargs):
        if str(url).startswith("http://agent.test/"):
            return httpx.Response(200, json={"result": kwargs["json"]})
        return await original_post(self, url, **kwargs)

    async def ws_request(self, *, agent_id, timeout, trace_step, **payload):
        self.db.mark_trace_delivery(payload["trace_id"], trace_step, agent_id)
        reply = await self._http.post("http://agent.test/ws-test", json=payload, timeout=timeout)
        return reply.json()

    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    monkeypatch.setattr(BusServer, "is_agent_ws_connected", lambda self, agent_id: True)
    monkeypatch.setattr(BusServer, "send_request_to_agent_ws", ws_request)
    with TestClient(app) as client:
        for agent_id in ("worker", "other", "sink"):
            db.register_agent(agent_id, "test", "http://agent.test", 0, "")
        yield client, db, directory


def test_startup_creates_and_reloads_principal_tokens(origin_bus):
    client, db, directory = origin_bus
    agents = directory / "agents"
    agent_files = list(agents.glob("*.token"))
    assert {path.name for path in agent_files} == {"agent-worker.token", "agent-other.token"}
    assert all(stat.S_IMODE(path.stat().st_mode) == 0o600 for path in agent_files)
    assert stat.S_IMODE(agents.stat().st_mode) == 0o700
    files = agent_files + list((directory / "clients").glob("*.token"))
    snapshot = {path: path.read_text().strip() for path in files}
    assert len(set(snapshot.values())) == len(files)

    for filename, identity in (
        ("agents/agent-worker.token", ("agent", "worker")),
        ("clients/mcp.token", ("mcp", "mcp")),
        ("clients/gateway.token", ("gateway", "gateway")),
        ("clients/operator.token", ("operator", "operator")),
    ):
        reply = _request(client, headers=_bearer(snapshot[directory / filename]), session_id="session-1")
        result = reply["result"]
        row, = db.get_trace(reply["trace_id"])
        assert (result["origin"], result["principal"]) == identity
        assert (row["origin"], row["principal"]) == identity
        assert (result["trace_id"], result["session_id"]) == (reply["trace_id"], "session-1")

    reloaded = create_app(db.db_path, config={"origin_token_dir": directory})
    with TestClient(reloaded) as second:
        db.register_agent("sink", "test", "http://agent.test", 0, "")
        reply = _request(second, headers=_bearer(snapshot[agents / "agent-worker.token"]))
        assert reply["result"]["origin"] == "agent"
    assert {path: path.read_text().strip() for path in files} == snapshot


@pytest.mark.parametrize("authorization", [None, "Basic fake", "Bearer invalid", "Bearer two words"])
def test_missing_invalid_and_body_credentials_are_untrusted(origin_bus, authorization):
    client, db, _ = origin_bus
    headers = {"Authorization": authorization} if authorization else None
    reply = _request(client, headers=headers, origin="operator", principal="worker")
    assert (reply["result"]["origin"], reply["result"]["principal"]) == ("unknown", None)
    row, = db.get_trace(reply["trace_id"])
    assert (row["origin"], row["principal"]) == ("unknown", None)


def test_completed_parent_requires_its_handling_agent_and_cannot_upgrade(origin_bus):
    client, db, directory = origin_bus
    agent = _bearer((directory / "agents" / "agent-worker.token").read_text().strip())
    other = _bearer((directory / "agents" / "agent-other.token").read_text().strip())
    gateway = _bearer((directory / "clients" / "gateway.token").read_text().strip())
    parent = _request(client, headers=gateway, agent_id="worker")["trace_id"]

    inherited = _request(client, headers=agent, parent_trace_id=parent)["result"]
    assert (inherited["origin"], inherited["principal"]) == ("gateway", "worker")
    assert _request(client, headers=other, parent_trace_id=parent)["result"]["origin"] == "unknown"
    assert _request(client, headers=agent, parent_trace_id="not-a-trace")["result"]["origin"] == "unknown"
    trusted_parent = _request(client, agent_id="worker", headers=agent)["trace_id"]
    assert _request(client, headers=agent, parent_trace_id=trusted_parent)["result"]["origin"] == "agent"
    forged = _request(client, parent_trace_id=trusted_parent, origin="agent", principal="worker")
    assert forged["result"]["origin"] == "unknown"
    assert _request(client, headers=gateway, parent_trace_id=trusted_parent)["result"]["origin"] == "gateway"

    with db.conn() as conn:
        conn.execute("UPDATE trace_steps SET finished_at = datetime('now', '-11 minutes') WHERE trace_id = ?", (parent,))
    assert _request(client, headers=agent, parent_trace_id=parent)["result"]["origin"] == "gateway"


def test_any_authenticated_parent_hop_is_eligible(origin_bus):
    client, db, directory = origin_bus
    worker = _bearer((directory / "agents" / "agent-worker.token").read_text().strip())
    other = _bearer((directory / "agents" / "agent-other.token").read_text().strip())
    db.record_trace_step("chain", 1, agent_id="worker", origin="unknown")
    db.mark_trace_delivery("chain", 1, "worker")
    db.record_trace_step("chain", 2, agent_id="other", origin="mcp")
    db.mark_trace_delivery("chain", 2, "other")
    db.record_trace_step("chain", 3, agent_id="worker", origin="gateway")
    assert _request(client, headers=worker, parent_trace_id="chain")["result"]["origin"] == "unknown"
    assert _request(client, headers=other, parent_trace_id="chain")["result"]["origin"] == "mcp"


def test_in_flight_mcp_origin_survives_nested_agent_request_and_id_collision(origin_bus, monkeypatch):
    client, _, directory = origin_bus
    mcp = _bearer((directory / "clients" / "mcp.token").read_text().strip())
    worker = _bearer((directory / "agents" / "agent-worker.token").read_text().strip())
    fallback_post = httpx.AsyncClient.post

    async def post(self, url, **kwargs):
        body = kwargs.get("json", {})
        if str(url).startswith("http://agent.test/") and body["operation"] == "fan_out":
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=client.app), base_url="http://testserver",
            ) as caller:
                parent = body["trace_id"]
                collision = await caller.post(
                    "/v1/request", json={"agent_id": "other", "operation": "echo", "trace_id": parent},
                    headers=worker,
                )
                child = await caller.post(
                    "/v1/request", json={"agent_id": "sink", "operation": "echo", "parent_trace_id": parent},
                    headers=worker,
                )
            return httpx.Response(200, json={"result": [collision.json(), child.json()]})
        return await fallback_post(self, url, **kwargs)

    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    parent = _request(client, headers=mcp, agent_id="worker", operation="fan_out", trace_id="named-parent")
    collision, child = parent["result"]
    assert parent["trace_id"] == "named-parent"
    assert collision["trace_id"] != parent["trace_id"]
    assert (child["result"]["origin"], child["result"]["principal"]) == ("mcp", "worker")


def test_planned_and_legacy_steps_do_not_prove_parent_delivery(origin_bus):
    client, db, directory = origin_bus
    worker = _bearer((directory / "agents" / "agent-worker.token").read_text().strip())
    db.record_trace_step("abandoned", 1, agent_id="worker", origin="mcp")
    db.record_trace_step("legacy", 1, agent_id="worker")
    assert _request(client, headers=worker, parent_trace_id="abandoned")["result"]["origin"] == "unknown"
    assert _request(client, headers=worker, parent_trace_id="legacy")["result"]["origin"] == "unknown"
def test_http_callback_downgrades_origin_but_cannot_prove_parent_delivery(origin_bus, monkeypatch):
    client, db, directory = origin_bus
    monkeypatch.setattr(BusServer, "is_agent_ws_connected", lambda self, agent_id: agent_id != "worker")
    operator = _bearer((directory / "clients" / "operator.token").read_text().strip())
    worker = _bearer((directory / "agents" / "agent-worker.token").read_text().strip())
    parent = _request(client, agent_id="worker", headers=operator, session_id="http-session")
    assert (parent["result"]["origin"], parent["result"]["session_id"]) == ("unknown", "http-session")
    row, = db.get_trace(parent["trace_id"])
    assert row["origin"] == "unknown"
    child = _request(client, headers=worker, parent_trace_id=parent["trace_id"])
    assert (child["result"]["origin"], child["result"]["principal"]) == ("unknown", "worker")


@pytest.mark.parametrize("remove_file", [False, True])
def test_replacing_install_rotates_and_revokes_token(origin_bus, remove_file):
    client, _, directory = origin_bus
    token_file = directory / "agents" / "agent-worker.token"
    original = token_file.read_text().strip()
    if remove_file:
        token_file.unlink()
    install = {"agent_type": "test", "id": "worker", "command": "replacement"}
    assert client.post("/v1/install", json=install, headers=BUS_AUTH).json()["status"] == "installed"
    replacement = token_file.read_text().strip()
    assert replacement != original
    assert _request(client, headers=_bearer(original))["result"]["origin"] == "unknown"
    assert _request(client, headers=_bearer(replacement))["result"]["origin"] == "agent"
    assert client.post("/v1/install", json=install, headers=BUS_AUTH).json()["status"] == "installed"
    assert token_file.read_text().strip() == replacement
    install["args"] = ["different-entrypoint"]
    assert client.post("/v1/install", json=install, headers=BUS_AUTH).json()["status"] == "installed"
    assert _request(client, headers=_bearer(replacement))["result"]["origin"] == "unknown"


def test_reinstall_without_a_credential_does_not_require_writable_storage(tmp_path):
    blocked = tmp_path / "not-a-directory"
    blocked.write_text("occupied")
    db = BusDB(str(tmp_path / "bus.db"))
    client = TestClient(create_app(
        db.db_path, config={"origin_token_dir": blocked / "credentials"}, bus_token=TEST_BUS_TOKEN,
    ))
    install = {"agent_type": "test", "id": "worker", "command": "original"}
    assert client.post("/v1/install", json=install, headers=BUS_AUTH).json()["status"] == "installed"
    install["command"] = "replacement"
    assert client.post("/v1/install", json=install, headers=BUS_AUTH).json()["status"] == "installed"
    assert db.get_installed_agent("worker")["command"] == "replacement"


def test_reinstall_fails_closed_when_existing_credential_cannot_rotate(origin_bus, monkeypatch):
    client, db, directory = origin_bus
    original = (directory / "agents" / "agent-worker.token").read_text().strip()

    def deny(*args, **kwargs):
        raise PermissionError

    monkeypatch.setattr("bus.origin_tokens._publish_file", deny)
    reply = client.post(
        "/v1/install", json={"agent_type": "test", "id": "worker", "command": "replacement"}, headers=BUS_AUTH,
    ).json()
    assert reply["error"] == "could not rotate agent origin credential"
    assert db.get_installed_agent("worker")["command"] == "unused"
    assert _request(client, headers=_bearer(original))["result"]["origin"] == "agent"


@pytest.mark.parametrize("source", ["override", "default", "missing"])
async def test_mcp_adapter_sends_only_bearer_and_existing_request_fields(origin_bus, monkeypatch, source):
    client, _, directory = origin_bus
    monkeypatch.setattr("bus.mcp_adapter.DEFAULT_ORIGIN_TOKEN_DIR", directory)
    if source == "default":
        monkeypatch.delenv("KHONLIANG_BUS_ORIGIN_TOKEN_FILE", raising=False)
    else:
        path = directory / "mcp-copy"
        if source == "override":
            path.write_bytes((directory / "clients" / "mcp.token").read_bytes())
        monkeypatch.setenv("KHONLIANG_BUS_ORIGIN_TOKEN_FILE", str(path))

    class CheckedTransport(httpx.ASGITransport):
        async def handle_async_request(self, request):
            assert set(json.loads(request.content)) == {"agent_id", "operation", "args", "timeout"}
            return await super().handle_async_request(request)

    async_client = httpx.AsyncClient
    with monkeypatch.context() as patch:
        patch.setattr(httpx, "AsyncClient", lambda **kw: async_client(transport=CheckedTransport(app=client.app), **kw))
        adapter = BusMCPAdapter("http://testserver")
    try:
        result = await adapter._async_request("sink", "echo", {})
        expected = ("unknown", None) if source == "missing" else ("mcp", "mcp")
        assert (result["result"]["origin"], result["result"]["principal"]) == expected
    finally:
        adapter._http.close()
        await adapter._async_http.aclose()


def test_spawn_loads_new_install_token_and_strips_inherited_credentials(tmp_path, monkeypatch):
    directory = tmp_path / "tokens"
    bus = BusServer(BusDB(str(tmp_path / "bus.db")), {"origin_token_dir": directory})
    bus.origin_tokens.load([])
    bus.db.install_agent("new/worker", "test", "unused", [], str(tmp_path), "")
    monkeypatch.setenv("KHONLIANG_BUS_ORIGIN_TOKEN", "not-the-agent-token")
    monkeypatch.setenv("KHONLIANG_BUS_ORIGIN_TOKEN_FILE", "/not/an/agent-token")
    children = []

    def start(*args, env, **kwargs):
        children.append(env)
        return SimpleNamespace(pid=123, poll=lambda: 0)

    monkeypatch.setattr("bus.server.subprocess.Popen", start)
    assert bus.start_agent("new/worker")["status"] == "started"
    token = children[0]["KHONLIANG_BUS_ORIGIN_TOKEN"]
    assert token == (directory / "agents" / "agent-new%2Fworker.token").read_text().strip()
    assert "KHONLIANG_BUS_ORIGIN_TOKEN_FILE" not in children[0]
    assert bus.origin_tokens.identify(f"Bearer {token}") == ("agent", "new/worker")

    canonical = bus.db.get_installed_agent("new/worker")
    for adhoc in (
        {**canonical, "id": "not-installed"},
        {**canonical, "command": "different-launch"},
    ):
        assert bus._start_process(adhoc)["status"] == "started"
        assert "KHONLIANG_BUS_ORIGIN_TOKEN" not in children[-1]
        assert "KHONLIANG_BUS_ORIGIN_TOKEN_FILE" not in children[-1]
    assert not (directory / "agents" / "agent-not-installed.token").exists()

    (directory / "agents" / "agent-new%2Fworker.token").write_text("replacement-credential\n")
    assert bus.restart_agent("new/worker")["status"] == "started"
    assert children[-1]["KHONLIANG_BUS_ORIGIN_TOKEN"] == "replacement-credential"
    assert bus.origin_tokens.identify(f"Bearer {token}") == ("unknown", None)
    assert bus.uninstall_agent("new/worker")["status"] == "uninstalled"
    assert bus.origin_tokens.identify("Bearer replacement-credential") == ("unknown", None)


def test_non_agent_subprocess_omits_origin_credentials(monkeypatch):
    monkeypatch.setenv("KHONLIANG_BUS_ORIGIN_TOKEN", "not-for-ps")
    monkeypatch.setenv("KHONLIANG_BUS_ORIGIN_TOKEN_FILE", "/not/for/ps")

    def no_procfs(*args):
        raise FileNotFoundError

    def run(args, *, env, **kwargs):
        assert "KHONLIANG_BUS_ORIGIN_TOKEN" not in env
        assert "KHONLIANG_BUS_ORIGIN_TOKEN_FILE" not in env
        return SimpleNamespace(returncode=0, stdout="process --id worker")

    monkeypatch.setattr("bus.server.open", no_procfs, raising=False)
    monkeypatch.setattr("bus.server.subprocess.run", run)
    assert _pid_argv(123) == ["process", "--id", "worker"]


def test_client_bearers_use_only_provisioned_verifiers(tmp_path):
    directory = tmp_path / "tokens"
    clients = directory / "clients"
    clients.mkdir(parents=True)
    (clients / "mcp.token").write_text("plaintext-only-credential\n")
    token = "verified-client-credential"
    digest = hashlib.sha256(token.encode()).hexdigest()
    (clients / CLIENT_VERIFIERS).write_text(json.dumps({"operator": digest}))
    bus = BusServer(BusDB(str(tmp_path / "bus.db")), {"origin_token_dir": directory})
    bus.origin_tokens.load([])
    assert not (clients / "operator.token").exists()
    assert bus.origin_tokens.identify(f"bEaReR {token}") == ("operator", "operator")
    assert bus.origin_tokens.identify("Bearer plaintext-only-credential") == ("unknown", None)


def test_provisioning_creates_isolated_directories_and_private_client_files(tmp_path, monkeypatch):
    # Keep real mode changes while allowing the test to run without root or
    # production system accounts.
    monkeypatch.setattr("bus.origin_tokens.pwd.getpwnam", lambda name: SimpleNamespace(pw_uid=1, pw_gid=1))
    monkeypatch.setattr("bus.origin_tokens.grp.getgrnam", lambda name: SimpleNamespace(gr_gid=1))
    monkeypatch.setattr("bus.origin_tokens.os.fchown", lambda *args: None)
    directory = tmp_path / "tokens"
    _provision(directory, "mcp-user")
    agents, clients = directory / "agents", directory / "clients"
    assert stat.S_IMODE(agents.stat().st_mode) == 0o700
    assert stat.S_IMODE(clients.stat().st_mode) == 0o755
    modes = {"mcp": 0o400, "gateway": 0o640, "operator": 0o600}
    credentials = {}
    for client, mode in modes.items():
        path = clients / f"{client}.token"
        assert stat.S_IMODE(path.stat().st_mode) == mode
        credentials[client] = path.read_text().strip()

    _provision(directory, "mcp-user")
    registry = OriginTokens(directory)
    registry.load(["worker"])
    for client, token in credentials.items():
        assert registry.identify(f"Bearer {token}") == (client, client)
    assert stat.S_IMODE((agents / "agent-worker.token").stat().st_mode) == 0o600


_LEGACY_TRACES = (
    "CREATE TABLE traces (trace_id TEXT, step INTEGER, agent_id TEXT, operation TEXT,"
    "args TEXT, started_at TEXT, finished_at TEXT, status TEXT, duration_ms INTEGER, error TEXT,"
    "PRIMARY KEY(trace_id, step))"
)


def test_legacy_trace_table_migrates_without_losing_steps(tmp_path):
    path = tmp_path / "old.db"
    with sqlite3.connect(path) as old:
        old.execute(_LEGACY_TRACES)
        old.execute(
            "INSERT INTO traces (trace_id, step, agent_id, args) VALUES ('legacy', 1, 'worker', '{\"a\":1}')",
        )
    for _ in range(2):
        db = BusDB(str(path))
        row, = db.get_trace("legacy")
        assert (row["agent_id"], row["args"], row["origin"], row["principal"]) == ("worker", {"a": 1}, None, None)


def test_trace_migration_after_rollback_merges_without_overwriting(tmp_path):
    path = tmp_path / "rollback.db"
    db = BusDB(str(path))
    db.record_trace_step("collision", 1, agent_id="worker", origin="mcp", principal="mcp")
    db.mark_trace_delivery("collision", 1, "worker")
    with sqlite3.connect(path) as old:
        old.execute(_LEGACY_TRACES)
        old.executemany(
            "INSERT INTO traces (trace_id, step, agent_id, started_at) VALUES (?, 1, ?, datetime('now'))",
            [("collision", "other"), ("during-rollback", "worker")],
        )
    db = BusDB(str(path))
    assert db.get_trace("collision")[0]["agent_id"] == "worker"
    assert db.parent_trace_origin("collision", "worker") == "mcp"
    assert db.get_trace("during-rollback")[0]["agent_id"] == "worker"
    assert db.parent_trace_origin("during-rollback", "worker") is None
    with db.conn() as conn:
        assert conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'traces'").fetchone() is None
