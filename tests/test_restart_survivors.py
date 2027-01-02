"""Agents that survive a bus restart must not be duplicated (bug_khonliang-bus_34085dfe).

The bus unit uses KillMode=process, so agent processes outlive a bus restart.
Their WebSockets drop when the old bus shuts down; the next bus must adopt
them instead of autostarting a second copy, and must be able to stop or
restart them even though it didn't spawn them.
"""

from __future__ import annotations

import subprocess
import sys
import time

import pytest
from fastapi import WebSocketDisconnect
from fastapi.testclient import TestClient

from bus.db import BusDB
from bus.server import BusServer, _pid_alive, create_app
from tests.conftest import agent_auth

SLEEPER = [sys.executable, "-c", "import time; time.sleep(60)"]


@pytest.fixture
def procs():
    started: list[subprocess.Popen] = []

    def spawn(*extra: str) -> subprocess.Popen:
        p = subprocess.Popen([*SLEEPER, *extra])
        started.append(p)
        return p

    yield spawn
    for p in started:
        if p.poll() is None:
            p.kill()
        p.wait()


def _install(db: BusDB, agent_id: str) -> None:
    db.install_agent(
        agent_id=agent_id, agent_type="test",
        command=sys.executable, args=["-c", "import time; time.sleep(60)"],
        cwd="/tmp", config="/tmp/cfg.yaml",
    )


def _register(db: BusDB, agent_id: str, pid: int) -> None:
    db.register_agent(
        agent_id=agent_id, agent_type="test", callback_url="ws://connected",
        pid=pid, version="", skills=[], collaborations=[],
    )


def _wait_dead(pid: int, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            return True
        time.sleep(0.05)
    return False


@pytest.mark.parametrize("authenticated", [True, False], ids=["authenticated", "legacy-warn"])
def test_ws_drop_keeps_live_agent_and_next_boot_adopts_it(tmp_path, procs, authenticated):
    """Adopt a verified survivor rather than spawning a second copy."""
    survivor = procs("--id", "a1")
    app = create_app(db_path=str(tmp_path / "bus.db"))
    with TestClient(app) as client:
        headers = agent_auth(client, "a1") if authenticated else {}
        with client.websocket_connect("/v1/agent", headers=headers) as ws:
            ws.send_json({"type": "register", "id": "a1", "pid": survivor.pid, "skills": []})
            assert ws.receive_json()["type"] == "registered"
        reg = {s["id"]: s for s in client.get("/v1/services").json()}["a1"]
        assert reg["status"] == "disconnected"

    db = BusDB(str(tmp_path / "bus.db"))
    _install(db, "a1")
    bus = BusServer(db)
    bus.reconcile_on_boot()
    result = bus.autostart_installed_agents()
    try:
        assert result["started"] == [] and result["skipped"] == ["a1"]
        assert bus._adopted == {"a1": survivor.pid}
        assert "a1" not in bus._processes
    finally:
        bus._stop_process("a1")


def test_warn_socket_cannot_claim_another_agents_pid(tmp_path, procs):
    other = procs("--id", "a2")
    client = TestClient(create_app(db_path=str(tmp_path / "bus.db")))
    with client.websocket_connect("/v1/agent") as ws:
        ws.send_json({"type": "register", "id": "a1", "pid": other.pid})
        assert ws.receive_json()["type"] == "registered"
        assert client.get("/v1/services").json()[0]["pid"] == 0
    assert client.get("/v1/services").json() == []


def test_request_to_disconnected_agent_fails_fast_and_keeps_row(tmp_path, procs):
    """While a survivor reconnects, a direct request must fail at once without
    downgrading its row (no HTTP retries against the ws:// placeholder)."""
    survivor = procs("--id", "a1")
    client = TestClient(create_app(db_path=str(tmp_path / "bus.db")))
    with client.websocket_connect("/v1/agent", headers=agent_auth(client, "a1")) as ws:
        ws.send_json({"type": "register", "id": "a1", "pid": survivor.pid, "skills": []})
        ws.receive_json()
    t0 = time.monotonic()
    r = client.post("/v1/request", json={"agent_id": "a1", "operation": "ping", "args": {}})
    assert time.monotonic() - t0 < 1.0
    assert "not connected" in str(r.json())
    reg = {s["id"]: s for s in client.get("/v1/services").json()}["a1"]
    assert reg["status"] == "disconnected"


def test_explicit_deregister_removes_row_even_with_live_pid(tmp_path, procs):
    p = procs()
    client = TestClient(create_app(db_path=str(tmp_path / "bus.db")))
    with client.websocket_connect("/v1/agent", headers=agent_auth(client, "a1")) as ws:
        ws.send_json({"type": "register", "id": "a1", "pid": p.pid, "skills": []})
        ws.receive_json()
        ws.send_json({"type": "deregister"})
    assert client.get("/v1/services").json() == []


def test_superseded_socket_close_keeps_newer_registration(tmp_path):
    """An authenticated reconnect remains live after the old socket closes."""
    app = create_app(db_path=str(tmp_path / "bus.db"), config={"ws_auth": "enforce"})
    client = TestClient(app)
    headers = agent_auth(client, "a1")
    with client.websocket_connect("/v1/agent", headers=headers) as new:
        with client.websocket_connect("/v1/agent", headers=headers) as old:
            old.send_json({"type": "register", "id": "a1", "skills": []})
            assert old.receive_json()["type"] == "registered"
            new.send_json({"type": "register", "id": "a1", "skills": []})
            assert new.receive_json()["type"] == "registered"
        services = client.get("/v1/services").json()
        assert [s["id"] for s in services] == ["a1"]
        assert services[0]["status"] == "healthy"
        new.send_json({"type": "heartbeat"})
        assert new.receive_json()["type"] == "pong"


def test_owner_can_reconnect_after_legacy_registration_during_bus_restart(tmp_path, procs):
    survivor = procs("--id", "a1")
    db = BusDB(str(tmp_path / "bus.db"))
    _install(db, "a1")
    config = {"lazy_eligible": ["a1"]}
    own_register = {"type": "register", "id": "a1", "pid": survivor.pid, "version": "1.0"}

    with TestClient(create_app(db.db_path, config=config)) as before:
        headers = agent_auth(before, "a1")
        with before.websocket_connect("/v1/agent", headers=headers) as owner:
            owner.send_json(own_register)
            assert owner.receive_json()["type"] == "registered"
    assert db.get_registration("a1")["status"] == "disconnected"

    with TestClient(create_app(db.db_path, config=config)) as after:
        with after.websocket_connect("/v1/agent") as legacy:
            legacy.send_json({"type": "register", "id": "a1", "version": "0.1"})
            assert legacy.receive_json()["type"] == "registered"
            with after.websocket_connect("/v1/agent", headers=headers) as owner:
                owner.send_json(own_register)
                assert owner.receive_json()["type"] == "registered"
                with pytest.raises(WebSocketDisconnect):
                    legacy.receive_json()
                owner.send_json({"type": "heartbeat"})
                assert owner.receive_json()["type"] == "pong"
                assert db.get_registration("a1")["version"] == "1.0"


def test_restart_stops_adopted_agent_before_spawning(tmp_path, procs):
    survivor = procs("--id", "a1")
    db = BusDB(str(tmp_path / "bus.db"))
    _install(db, "a1")
    _register(db, "a1", survivor.pid)
    bus = BusServer(db)
    bus.autostart_installed_agents()
    assert bus._adopted == {"a1": survivor.pid}
    try:
        result = bus.restart_agent("a1")
        assert result["status"] == "started" and result["pid"] != survivor.pid
        assert survivor.wait(timeout=10) is not None
        assert bus._adopted == {}
    finally:
        bus._stop_process("a1")


def test_stop_refuses_pid_without_matching_agent_argv(tmp_path, procs):
    """A stored pid alone (reboot / pid reuse) must never be signalled."""
    unrelated = procs("--id", "someone-else")
    db = BusDB(str(tmp_path / "bus.db"))
    _install(db, "a1")
    _register(db, "a1", unrelated.pid)
    bus = BusServer(db)
    assert bus.stop_agent("a1")["status"] == "stopped"
    time.sleep(0.3)
    assert unrelated.poll() is None


def test_supervisor_relaunches_adopted_agent_when_it_dies(tmp_path, procs):
    survivor = procs("--id", "a1")
    db = BusDB(str(tmp_path / "bus.db"))
    _install(db, "a1")
    _register(db, "a1", survivor.pid)
    bus = BusServer(db)
    bus.autostart_installed_agents()
    survivor.kill()
    survivor.wait()
    assert _wait_dead(survivor.pid)
    try:
        result = bus.supervise_once()
        assert result["restarted"] == ["a1"]
        assert "a1" in bus._processes and bus._adopted == {}
    finally:
        bus._stop_process("a1")
