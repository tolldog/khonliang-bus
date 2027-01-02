import hashlib
import hmac
import time

import httpx
import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from bus.db import WEBHOOK_REPLAY_RETENTION_SECONDS
from bus.mcp_adapter import BusMCPAdapter
from bus.server import create_app
from tests.conftest import BUS_AUTH, TEST_BUS_TOKEN, agent_auth


@pytest.mark.parametrize("mode, status", [("warn", 200), ("enforce", 401)])
def test_http_gate_protects_health_and_docs_but_not_root(tmp_path, caplog, mode, status):
    app = create_app(str(tmp_path / "db"), {"edge": {"routes": {"mode": mode}}}, bus_token=TEST_BUS_TOKEN)
    with TestClient(app) as client:
        assert client.get("/v1/health").status_code == status
        assert client.get("/v1/health", headers=agent_auth(client, "probe")).status_code == 200
        assert client.get("/v1/health", headers=BUS_AUTH).status_code == status
        assert client.get("/docs").status_code == status
        caplog.clear()
        assert client.get("/").status_code == 204
        assert "edge_route_denial" not in caplog.text
        if mode == "enforce":
            assert client.post("/").status_code == 401


def test_named_laptop_bearer_cannot_use_admin_routes(tmp_path):
    token = "laptop-test-token"
    app = create_app(str(tmp_path / "db"), {"edge": {
        "routes": {"mode": "enforce"},
        "toll_devices": {"test-laptop": hashlib.sha256(token.encode()).hexdigest()},
    }}, bus_token=TEST_BUS_TOKEN)
    with TestClient(app) as client:
        headers = {"Authorization": f"Bearer {token}"}
        assert client.get("/v1/health", headers=headers).status_code == 200
        assert client.get("/v1/webhooks/manage/check_funnel", headers=headers).status_code == 401
        assert client.get("/v1/webhooks/manage/check_funnel", headers=BUS_AUTH).status_code == 400
        assert client.get("/v1/install", headers=BUS_AUTH).status_code == 200
        assert client.get("/v1/install").status_code == 401


def test_warn_logs_template_without_path_arguments(tmp_path, caplog):
    app = create_app(str(tmp_path / "db"))
    with TestClient(app) as client:
        assert client.get("/v1/session/hidden-path-value?value=hidden-query").json() == {"error": "session not found"}
    assert "mode=warn route=GET /v1/session/{session_id} principal_kind=unknown" in caplog.text
    assert "hidden-path-value" not in caplog.text
    assert "hidden-query" not in caplog.text


def test_denial_logs_are_rate_limited_per_route_and_kind(tmp_path, caplog):
    app = create_app(str(tmp_path / "db"), {"edge": {"routes": {"mode": "enforce"}}}, bus_token=TEST_BUS_TOKEN)
    with TestClient(app) as client:
        for _ in range(3):
            assert client.get("/v1/health").status_code == 401
        assert client.get("/v1/install").status_code == 401
        assert client.get("/v1/health", headers=BUS_AUTH).status_code == 401
    assert caplog.text.count("route=GET /v1/health principal_kind=unknown") == 1
    assert caplog.text.count("route=GET /v1/health principal_kind=admin") == 1
    assert caplog.text.count("route=GET /v1/install principal_kind=unknown") == 1


def test_agent_ws_rejects_unlisted_frame_even_with_bearer(tmp_path):
    app = create_app(str(tmp_path / "db"), {"edge": {"routes": {"mode": "enforce"}}})
    with TestClient(app) as client:
        with client.websocket_connect("/v1/agent", headers=agent_auth(client, "peer")) as ws:
            ws.send_json({"type": "register", "id": "peer"})
            assert ws.receive_json()["type"] == "registered"
            ws.send_json({"type": "future-action", "payload": "not logged"})
            with pytest.raises(WebSocketDisconnect) as closed:
                ws.receive_json()
            assert closed.value.code == 1008


def _signed_headers(raw, timestamp):
    event, delivery = "push", "example-delivery"
    signed = f"{timestamp}.{event}.{delivery}.".encode() + raw
    return {
        "X-GitHub-Event": event,
        "X-GitHub-Delivery": delivery,
        "X-Khonliang-Webhook-Timestamp": str(timestamp),
        "X-Khonliang-Webhook-Signature": f"sha256={hmac.new(b'envelope-test-key', signed, hashlib.sha256).hexdigest()}",
    }


def test_webhook_freshness_metadata_binding_and_persistent_replay(tmp_path):
    db = str(tmp_path / "db")
    config = {"edge": {"routes": {"mode": "enforce"}}, "github_webhook_envelope_secret": "envelope-test-key"}
    endpoint = "/v1/webhooks/github"
    raw = b'{"ref":"refs/heads/example"}'
    now = int(time.time())
    headers = _signed_headers(raw, now)
    with TestClient(create_app(db, config)) as client:
        assert client.post(endpoint, content=raw).status_code == 401
        assert client.post(endpoint, content=raw, headers={**headers, "X-GitHub-Event": "ping"}).status_code == 401
        assert client.post(endpoint, content=raw, headers=_signed_headers(raw, now - 301)).status_code == 401
        assert client.post(endpoint, content=raw, headers=headers).status_code == 200
    with TestClient(create_app(db, config)) as client:
        assert client.post(endpoint, content=raw, headers=headers).status_code == 409
        assert len(client.app.state.bus.db.get_messages("github.push")) == 1
        # Old receipts are pruned by the next authenticated event.
        with client.app.state.bus.db.conn() as conn:
            conn.execute("UPDATE webhook_receipts SET received_at = ?",
                         (now - WEBHOOK_REPLAY_RETENTION_SECONDS - 1,))
        other = b'{"ref":"refs/heads/other"}'
        assert client.post(endpoint, content=other, headers=_signed_headers(other, now)).status_code == 200
        # Aging a row out allows a newly signed delivery of that body, not a
        # stale envelope; the original signature is still subject to freshness.
        assert client.post(endpoint, content=raw, headers=_signed_headers(raw, now)).status_code == 200


def test_warn_native_webhook_replay_logs_without_blocking(tmp_path, caplog):
    config = {"github_webhook_secret": "native-test-key"}
    raw = b'{"ref":"refs/heads/example"}'
    signature = hmac.new(b"native-test-key", raw, hashlib.sha256).hexdigest()
    headers = {"X-Hub-Signature-256": f"sha256={signature}", "X-GitHub-Event": "push"}
    with TestClient(create_app(str(tmp_path / "db"), config)) as client:
        assert client.post("/v1/webhooks/github", content=raw, headers=headers).status_code == 200
        headers["X-GitHub-Delivery"] = "not-the-original-delivery"
        assert client.post("/v1/webhooks/github", content=raw, headers=headers).status_code == 200
        assert "route=POST /v1/webhooks/github:replay principal_kind=webhook" in caplog.text
        assert len(client.app.state.bus.db.get_messages("github.push")) == 2


@pytest.mark.parametrize("capture", [False, True])
def test_dispatch_trace_payload_capture_is_opt_in(tmp_path, monkeypatch, capture):
    config = {"traces": {"payload_capture": True}} if capture else None
    app = create_app(str(tmp_path / "db"), config)

    async def callback(*args, **kwargs):
        return httpx.Response(400, json={"error": "callback error detail"})

    monkeypatch.setattr(app.state.bus._http, "post", callback)
    with TestClient(app) as client:
        credentials = agent_auth(client, "peer")
        response = client.post("/v1/register", headers=credentials, json={
            "id": "peer", "callback": "http://127.0.0.1:1", "pid": 0,
        })
        assert response.status_code == 200
        result = client.post("/v1/request", headers=credentials, json={
            "agent_id": "peer", "operation": "test", "args": {"text": "trace payload"}, "timeout": 0.1,
        }).json()
        step, = client.get(f"/v1/trace/{result['trace_id']}", headers=credentials).json()
        assert step["args"] == ({"text": "trace payload"} if capture else None)
        assert "callback error detail" in step["error"] if capture else step["error"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("bus_url", ["https://bus.example", "http://100.64.0.1"])
async def test_remote_mcp_token_file_prefers_https_but_accepts_tailnet_http(tmp_path, bus_url):
    token = tmp_path / "mcp.token"
    token.write_text("device-test-token\n")
    with pytest.raises(ValueError, match="HTTPS"):
        BusMCPAdapter("http://bus.example", origin_token_file=token)
    adapter = BusMCPAdapter(bus_url, origin_token_file=token)
    try:
        assert adapter._http.build_request("GET", f"{adapter.bus_url}/v1/health").headers["authorization"] == "Bearer device-test-token"
        assert not adapter._lifecycle_headers["Authorization"]
    finally:
        adapter._http.close()
        await adapter._async_http.aclose()
