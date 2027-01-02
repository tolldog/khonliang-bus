"""Tests for the WebSocket agent protocol."""

from __future__ import annotations

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi import WebSocketDisconnect
from fastapi.testclient import TestClient

from bus.db import BusDB
from bus.server import create_app
from tests.conftest import agent_auth


@pytest.fixture
def client(tmp_path):
    app = create_app(db_path=str(tmp_path / "test.db"))
    return TestClient(app)


@pytest.mark.parametrize("use_other_credential", [False, True])
def test_enforce_rejects_mismatched_agent_identity(tmp_path, use_other_credential):
    app = create_app(str(tmp_path / "test.db"), config={"ws_auth": "enforce"})
    with TestClient(app) as client:
        headers = agent_auth(client, "other") if use_other_credential else {}
        with client.websocket_connect("/v1/agent", headers=headers) as ws:
            ws.send_json({"type": "register", "id": "target"})
            assert ws.receive_json()["type"] == "register_error"
            with pytest.raises(WebSocketDisconnect) as closed:
                ws.receive_json()
            assert closed.value.code == 1008
        assert client.get("/v1/services").json() == []


def test_warn_registration_cannot_replace_an_authenticated_connection(client):
    with client.websocket_connect("/v1/agent", headers=agent_auth(client, "target")) as current:
        current.send_json({"type": "register", "id": "target"})
        assert current.receive_json()["type"] == "registered"
        with client.websocket_connect("/v1/agent") as rejected:
            rejected.send_json({"type": "register", "id": "target"})
            assert rejected.receive_json()["type"] == "register_error"
        current.send_json({"type": "heartbeat"})
        assert current.receive_json()["type"] == "pong"


@pytest.mark.parametrize("owner_transport", ["ws", "http"])
def test_authenticated_owner_reclaims_legacy_registration(tmp_path, owner_transport):
    app = create_app(str(tmp_path / "test.db"))
    with TestClient(app) as client, ThreadPoolExecutor(max_workers=1) as pool:
        own = agent_auth(client, "target")
        with client.websocket_connect("/v1/agent") as legacy:
            legacy.send_json({"type": "register", "id": "target", "skills": [{"name": "legacy"}]})
            assert legacy.receive_json()["type"] == "registered"
            pending = pool.submit(client.post, "/v1/request", json={
                "agent_id": "target", "operation": "echo", "timeout": 3,
            })
            assert legacy.receive_json()["operation"] == "echo"
            if owner_transport == "ws":
                with client.websocket_connect("/v1/agent", headers=own) as owner:
                    owner.send_json({"type": "register", "id": "target", "skills": [{"name": "owner"}]})
                    assert owner.receive_json()["type"] == "registered"
                    with pytest.raises(WebSocketDisconnect):
                        legacy.receive_json()
                    owner.send_json({"type": "heartbeat"})
                    assert owner.receive_json()["type"] == "pong"
                    assert client.get("/v1/services").json()[0]["skills"] == ["owner"]
            else:
                result = client.post("/v1/register", headers=own, json={
                    "id": "target", "callback": "http://agent.test", "pid": 0,
                    "skills": [{"name": "owner"}],
                })
                assert result.json()["status"] == "registered"
                with pytest.raises(WebSocketDisconnect):
                    legacy.receive_json()
        assert pending.result(timeout=1).json()["error"] == "agent target disconnected"
        if owner_transport == "http":
            assert client.get("/v1/services").json()[0]["skills"] == ["owner"]
            with client.websocket_connect("/v1/agent") as rejected:
                rejected.send_json({"type": "register", "id": "target"})
                assert "healthy HTTP registration" in rejected.receive_json()["error"]
            assert client.get("/v1/services").json()[0]["skills"] == ["owner"]


def test_warn_socket_is_not_type_routable_or_a_collaborator(tmp_path):
    app = create_app(str(tmp_path / "test.db"))
    with TestClient(app) as client:
        client.post("/v1/register", headers=agent_auth(client, "manager"), json={
            "id": "manager", "callback": "http://agent.test", "pid": 0,
            "collaborations": [{"name": "workflow", "requires": ["worker"]}],
        }).raise_for_status()
        with client.websocket_connect("/v1/agent") as legacy:
            legacy.send_json({
                "type": "register", "id": "legacy-worker", "agent_type": "worker",
                "collaborations": [{"name": "legacy_workflow"}],
            })
            assert legacy.receive_json()["type"] == "registered"
            result = client.post("/v1/request", json={
                "agent_type": "worker", "operation": "echo", "timeout": 0.2,
            }).json()
            assert result["error"] == "no healthy agent found for worker"
            flows = client.get("/v1/flows").json()
            assert flows["available"] == []
            assert [flow["name"] for flow in flows["unavailable"]] == ["workflow"]


def test_warn_delivers_without_trust_or_parent_proof(tmp_path, caplog):
    app = create_app(str(tmp_path / "test.db"))
    with TestClient(app) as client, ThreadPoolExecutor(max_workers=1) as pool:
        caller = agent_auth(client, "caller")
        with client.websocket_connect("/v1/agent") as ws:
            ws.send_json({"type": "register", "id": "target"})
            assert ws.receive_json()["type"] == "registered"
            request = pool.submit(client.post, "/v1/request", headers=caller, json={
                "agent_id": "target", "operation": "echo", "timeout": 1,
            })
            delivery = ws.receive_json()
            assert delivery["operation"] == "echo"
            assert delivery["origin"] == "unknown"
            ws.send_json({"type": "response", "correlation_id": delivery["correlation_id"], "result": "ok"})
            assert request.result(timeout=2).json()["result"] == "ok"
            assert app.state.bus.db.parent_trace_origin(delivery["trace_id"], "target") is None
    assert "edge_route_denial mode=warn route=WS /v1/agent:register principal_kind=unknown" in caplog.text


def test_real_inflight_delivery_can_lower_only_its_recipient_origin(tmp_path):
    app = create_app(str(tmp_path / "test.db"), config={"ws_auth": "enforce"})
    with TestClient(app) as client, ThreadPoolExecutor(max_workers=2) as pool:
        worker = agent_auth(client, "worker")
        other = agent_auth(client, "other")
        with (
            client.websocket_connect("/v1/agent", headers=worker) as ws,
            client.websocket_connect("/v1/agent", headers=other) as sink,
        ):
            ws.send_json({"type": "register", "id": "worker"})
            assert ws.receive_json()["type"] == "registered"
            sink.send_json({"type": "register", "id": "other"})
            assert sink.receive_json()["type"] == "registered"
            parent = pool.submit(client.post, "/v1/request", json={
                "agent_id": "worker", "operation": "outer", "timeout": 3,
            })
            outer = ws.receive_json()
            assert outer["operation"] == "outer"
            for headers, trace, expected in (
                (worker, outer["trace_id"], "unknown"),
                (other, outer["trace_id"], "unknown"),
                (worker, "missing", "unknown"),
                (worker, "", "unknown"),
                (worker, None, "agent"),
            ):
                child = pool.submit(client.post, "/v1/request", headers=headers, json={
                    "agent_id": "other", "operation": "inner", "parent_trace_id": trace, "timeout": 1,
                })
                inner = sink.receive_json()
                assert inner["origin"] == expected
                sink.send_json({"type": "response", "correlation_id": inner["correlation_id"], "result": "ok"})
                assert child.result(timeout=2).json()["result"] == "ok"
            ws.send_json({"type": "response", "correlation_id": outer["correlation_id"], "result": "ok"})
            assert parent.result(timeout=2).json()["result"] == "ok"


def test_subscription_cursor_is_bound_to_authenticated_agent(client):
    published = client.post("/v1/publish", json={"topic": "shared", "payload": "queued"}).json()
    own = agent_auth(client, "reader")
    ack = {"topic": "shared", "subscriber_id": "reader", "message_id": published["id"]}
    assert client.post("/v1/ack", json=ack).status_code == 401
    assert client.post("/v1/wait", json={"topics": ["shared"], "subscriber_id": "reader", "timeout": 0}).status_code == 401
    with client.websocket_connect("/v1/subscribe") as ws:
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 1008
    with client.websocket_connect("/v1/subscribe", headers=own) as ws:
        ws.send_json({"topic": "shared", "subscriber_id": "another-agent"})
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 1008
    with client.websocket_connect("/v1/subscribe", headers=own) as ws:
        ws.send_json({"topic": "shared", "subscriber_id": "reader"})
        assert ws.receive_json()["payload"] == "queued"


def test_http_agent_registration_requires_the_matching_token(client):
    body = {"id": "target", "callback": "http://agent.test", "pid": 0}
    own = agent_auth(client, "target")
    other = agent_auth(client, "other")
    for headers in ({}, other):
        assert client.post("/v1/register", headers=headers, json=body).status_code == 401
    assert client.post("/v1/register", headers=own, json=body).json()["status"] == "registered"
    for operation in ("heartbeat", "deregister"):
        assert client.post(f"/v1/{operation}", headers=other, json={"id": "target"}).status_code == 401
    assert client.post("/v1/deregister", headers=own, json={"id": "target"}).json()["status"] == "deregistered"


def test_agent_ws_register_and_services(client):
    """Agent connects via WebSocket, registers, appears in services."""
    with client.websocket_connect("/v1/agent") as ws:
        ws.send_json({
            "type": "register",
            "id": "ws-agent-1",
            "agent_type": "researcher",
            "version": "0.6.4",
            "pid": 1234,
            "skills": [
                {"name": "find_papers", "description": "Search for papers"},
                {"name": "synergize", "description": "Generate FRs"},
            ],
        })
        resp = ws.receive_json()
        assert resp["type"] == "registered"
        assert resp["id"] == "ws-agent-1"

        # Agent should be visible in services
        services = client.get("/v1/services").json()
        assert len(services) == 1
        assert services[0]["id"] == "ws-agent-1"
        assert services[0]["skill_count"] == 2


def test_agent_ws_heartbeat(client):
    with client.websocket_connect("/v1/agent") as ws:
        ws.send_json({"type": "register", "id": "ws-hb", "skills": []})
        ws.receive_json()  # registered

        ws.send_json({"type": "heartbeat"})
        resp = ws.receive_json()
        assert resp["type"] == "pong"


def test_agent_ws_deregister(client):
    with client.websocket_connect("/v1/agent") as ws:
        ws.send_json({"type": "register", "id": "ws-dereg", "skills": []})
        ws.receive_json()

        assert len(client.get("/v1/services").json()) == 1

        ws.send_json({"type": "deregister"})

    # After deregister + disconnect, agent should be gone
    assert len(client.get("/v1/services").json()) == 0


def test_agent_ws_disconnect_deregisters(client):
    """Agent disconnecting without explicit deregister still cleans up."""
    with client.websocket_connect("/v1/agent") as ws:
        ws.send_json({"type": "register", "id": "ws-disc", "skills": []})
        ws.receive_json()

    # Connection closed — agent should be deregistered
    assert len(client.get("/v1/services").json()) == 0


def test_agent_ws_publish(client):
    with client.websocket_connect("/v1/agent") as ws:
        ws.send_json({"type": "register", "id": "ws-pub", "skills": []})
        ws.receive_json()

        ws.send_json({
            "type": "publish",
            "topic": "test.event",
            "payload": {"key": "val"},
        })

    # Message should be stored
    status = client.get("/v1/status").json()
    assert status["registered_agents"] == 0  # disconnected


def test_agent_ws_gap_report(client):
    with client.websocket_connect("/v1/agent") as ws:
        ws.send_json({"type": "register", "id": "ws-gap", "skills": []})
        ws.receive_json()

        ws.send_json({
            "type": "gap",
            "operation": "do_something",
            "reason": "I don't know how to do this",
            "context": {"requested_by": "developer"},
        })

    gaps = client.get("/v1/gaps").json()
    assert len(gaps) == 1
    assert gaps[0]["operation"] == "do_something"
    assert gaps[0]["reason"] == "I don't know how to do this"


def test_agent_ws_feedback_report(client):
    with client.websocket_connect("/v1/agent") as ws:
        ws.send_json({"type": "register", "id": "ws-feedback", "skills": []})
        ws.receive_json()

        ws.send_json({
            "type": "feedback",
            "kind": "friction",
            "operation": "run_tests",
            "category": "token",
            "severity": "medium",
            "message": "raw pytest output was too large",
            "context": {"raw_bytes": 100000},
            "suggestion": "store raw output as artifact",
        })

    feedback = client.get("/v1/feedback", params={"kind": "friction"}).json()
    assert len(feedback) == 1
    assert feedback[0]["agent_id"] == "ws-feedback"
    assert feedback[0]["category"] == "token"
    assert feedback[0]["context"]["raw_bytes"] == 100000


def test_agent_ws_request_round_trip(tmp_path):
    """Full WS round-trip: bus dispatches a request to the agent, agent responds.

    Uses ``with TestClient(app) as client`` so that HTTP requests and the WS
    handler share the same anyio event loop (portal), which is required for
    asyncio.Future-based request/response correlation to work in tests.
    """
    app = create_app(db_path=str(tmp_path / "test.db"))
    registered = threading.Event()

    def agent(ws):
        ws.send_json({
            "type": "register",
            "id": "ws-roundtrip",
            "agent_type": "echo",
            "skills": [{"name": "echo", "description": "echo args"}],
        })
        ws.receive_json()  # registered confirmation
        registered.set()

        # Wait for a request from the bus then echo it back
        msg = ws.receive_json()
        assert msg["type"] == "request"
        assert msg["operation"] == "echo"
        ws.send_json({
            "type": "response",
            "correlation_id": msg["correlation_id"],
            "result": {"echoed": msg["args"]},
        })

    with TestClient(app) as client:
        with client.websocket_connect("/v1/agent") as ws:
            t = threading.Thread(target=agent, args=(ws,), daemon=True)
            t.start()
            registered.wait(timeout=2)

            r = client.post("/v1/request", json={
                "agent_id": "ws-roundtrip",
                "operation": "echo",
                "args": {"msg": "hello"},
                "timeout": 5.0,
            }).json()

            t.join(timeout=5)
            assert not t.is_alive(), "agent thread did not finish in time"

    assert "result" in r, f"expected result, got: {r}"
    assert r["result"] == {"echoed": {"msg": "hello"}}


@pytest.mark.parametrize("capture", [None, False])
def test_agent_ws_async_request_creates_result_artifact(tmp_path, capture):
    """Async requests return a receipt and persist the eventual result."""
    directory = tmp_path / "tokens"
    db = BusDB(str(tmp_path / "test.db"))
    db.install_agent("async-caller", "test", "unused", [], str(tmp_path), "")
    config = {"origin_token_dir": directory, "lazy_eligible": ["async-caller"]}
    if capture is not None:
        config["async_results"] = {"payload_capture": capture}
    app = create_app(db_path=db.db_path, config=config)
    registered = threading.Event()
    observed = {}

    def agent(ws):
        ws.send_json({
            "type": "register",
            "id": "ws-async",
            "agent_type": "echo",
            "skills": [{"name": "echo", "description": "echo args"}],
        })
        ws.receive_json()
        registered.set()

        msg = ws.receive_json()
        assert msg["type"] == "request"
        assert msg["operation"] == "echo"
        observed.update(msg)
        ws.send_json({
            "type": "response",
            "correlation_id": msg["correlation_id"],
            "result": {"echoed": msg["args"]},
        })

    with TestClient(app) as client:
        with client.websocket_connect("/v1/agent", headers=agent_auth(client, "ws-async")) as ws:
            t = threading.Thread(target=agent, args=(ws,), daemon=True)
            t.start()
            assert registered.wait(timeout=2), "agent did not register in time"

            receipt = client.post("/v1/request", json={
                "agent_id": "ws-async",
                "operation": "echo",
                "args": {"msg": "hello"},
                "timeout": 5.0,
                "async_mode": True,
                "session_id": "async-session",
            }, headers={
                "Authorization": f"Bearer {(directory / 'agents' / 'agent-async-caller.token').read_text().strip()}",
            }).json()

            assert receipt["status"] == "accepted"
            assert receipt["trace_id"].startswith("t-")
            artifact_id = receipt["artifact_id"]
            assert receipt["artifact"] == {
                "id": artifact_id,
                "kind": "async_request_result",
                "available": False,
            }

            t.join(timeout=5)
            assert not t.is_alive(), "agent thread did not finish in time"
            assert (observed["origin"], observed["principal"]) == ("agent", "async-caller")
            assert (observed["trace_id"], observed["session_id"]) == (receipt["trace_id"], "async-session")
            trace, = client.get(f"/v1/trace/{receipt['trace_id']}").json()
            assert (trace["origin"], trace["principal"]) == ("agent", "async-caller")

            deadline = time.monotonic() + 5
            meta = {"error": "artifact not found"}
            while time.monotonic() < deadline:
                meta = client.get(f"/v1/artifacts/{artifact_id}").json()
                if "error" not in meta:
                    break
                time.sleep(0.05)

            assert "error" not in meta
            assert meta["kind"] == "async_request_result"
            assert meta["producer"] == "ws-async"
            assert meta["trace_id"] == receipt["trace_id"]
            assert meta["metadata"]["status"] == "ok"

            content = client.get(f"/v1/artifacts/{artifact_id}/content").json()
            payload = json.loads(content["text"])
            assert payload["status"] == "ok"
            if capture is False:
                assert "result" not in payload and "error" not in payload
            else:
                assert payload["result"] == {"echoed": {"msg": "hello"}}

def test_ws_register_persists_welcome(client):
    """fr_khonliang-bus_f96722dd: WS register path must persist welcome
    alongside the registration — parity with the HTTP path. Without this
    coverage, a regression that only broke WS-side persistence would
    slip through (no other test exercises that code path).
    """
    welcome = {
        "agent_id": "ws-welcomed",
        "agent_type": "researcher",
        "version": "0.1.0",
        "role": "test fixture",
        "skill_count": 1,
    }
    with client.websocket_connect("/v1/agent") as ws:
        ws.send_json({
            "type": "register",
            "id": "ws-welcomed",
            "agent_type": "researcher",
            "version": "0.1.0",
            "pid": 4242,
            "skills": [{"name": "find", "description": "d"}],
            "welcome": welcome,
        })
        ws.receive_json()  # registered

    # After disconnect: welcome still retrievable (survives-deregister
    # invariant), agent removed from services.
    body = client.get("/v1/agents/ws-welcomed/welcome").json()
    assert body["welcome"] == welcome


def test_ws_register_without_welcome_stores_nothing(client):
    """Backward compat: pre-PR#25 bus-lib agents on the WS path omit
    welcome — bus stores nothing; GET returns 404."""
    with client.websocket_connect("/v1/agent") as ws:
        ws.send_json({
            "type": "register",
            "id": "ws-legacy",
            "skills": [],
        })
        ws.receive_json()
    assert client.get("/v1/agents/ws-legacy/welcome").status_code == 404


def test_ws_register_ignores_non_dict_welcome(client):
    """Defensive: a WS client sending a non-dict welcome (string, list,
    int, ...) must not break registration. Bus silently ignores the field;
    register succeeds; GET returns 404."""
    with client.websocket_connect("/v1/agent") as ws:
        ws.send_json({
            "type": "register",
            "id": "ws-bad-welcome",
            "skills": [],
            "welcome": "not a dict",
        })
        ws.receive_json()
    assert client.get("/v1/agents/ws-bad-welcome/welcome").status_code == 404


def test_ws_register_oversized_welcome_still_registers(client, db):
    """Parity with HTTP path: oversized welcome from one agent must not
    block its registration. The welcome is logged + skipped; the agent
    appears in services + skills (with the registration intact); only the
    welcome catalog is empty for that agent."""
    oversized = {"agent_id": "x", "padding": "x" * (db.MAX_WELCOME_BYTES + 1024)}
    with client.websocket_connect("/v1/agent") as ws:
        ws.send_json({
            "type": "register",
            "id": "ws-big-welcome",
            "skills": [{"name": "do_thing"}],
            "welcome": oversized,
        })
        ws.receive_json()  # registered — not blocked
        services = client.get("/v1/services").json()
        assert any(s["id"] == "ws-big-welcome" for s in services)
    # But the welcome got dropped.
    assert client.get("/v1/agents/ws-big-welcome/welcome").status_code == 404

