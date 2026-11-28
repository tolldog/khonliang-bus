from __future__ import annotations

import asyncio
import hashlib
import json
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi.testclient import TestClient

from bus.mcp_adapter import BusMCPAdapter
from bus.response_envelope import ResponseBudget
from bus.server import BusServer, create_app

store_client = pytest.importorskip("khonliang_bus.store_client")


@pytest.fixture
def store(monkeypatch):
    fake = AsyncMock(spec=store_client.StoreClient)
    monkeypatch.setattr(store_client, "StoreClient", lambda _requester: fake)
    return fake


def test_store_artifact_routes_forward_old_ids_and_typed_errors(db, store):
    source = {"id": "art_imported", "kind": "tool_result", "size_bytes": 4}
    distilled = {"id": "art_existing_cache", "ttl": "2027-01-01T00:00:00Z"}
    store.artifact_metadata.return_value = source
    store.artifact_get.return_value = {"artifact": source, "text": "body", "truncated": False}
    store.artifact_list.return_value = {"artifacts": [source]}
    store.artifact_create.return_value = {"id": "art_store_assigned"}
    store.artifact_distill.return_value = {
        "source_artifact": source["id"], "distilled_artifact": distilled, "digest": "cached",
    }
    store.artifact_distill_many.return_value = {
        "source_artifacts": [source["id"]], "distilled_artifact": distilled, "digest": "cached",
    }
    with TestClient(create_app(db.db_path, {"artifacts": {"backend": "store", "write_fence": True}})) as client:
        assert client.get("/v1/artifacts/art_imported").json() == source
        assert client.get("/v1/artifacts/art_imported/content?offset=1").json()["text"] == "body"
        store.artifact_get.assert_awaited_once_with("art_imported", offset=1, max_chars=4000)
        assert client.get("/v1/artifacts?kind=tool_result").json() == [source]
        args = {"title": "sample", "kind": "tool_result", "content": "body"}
        assert client.post("/v1/artifacts", json=args).json() == {"id": "art_store_assigned"}
        assert "id" not in store.artifact_create.await_args.kwargs
        assert client.post("/v1/artifacts", json={**args, "id": "art_caller"}).status_code == 422
        assert store.artifact_create.await_count == 1

        response = client.post("/v1/artifacts/art_imported/distill", json={"cache_ttl_seconds": 20})
        assert response.json()["distilled_artifact"] == distilled
        store.artifact_distill.assert_awaited_once_with(
            "art_imported", mode="brief", purpose="", max_chars=4000, cache=True, cache_ttl_seconds=20,
        )
        args = {"ids": ["art_imported"], "purpose": "triage", "max_chars": 750}
        response = client.post("/v1/artifacts/distill_many", json=args)
        assert response.json()["distilled_artifact"] == distilled
        store.artifact_distill_many.assert_awaited_once_with(**args)

        store.artifact_distill.side_effect = store_client.StoreNotFound("gone")
        response = client.post("/v1/artifacts/art_old/distill", json={})
        assert response.status_code == 404
        assert response.json() == {"error": {"code": "store_not_found", "message": "gone"}}
        store.artifact_distill_many.side_effect = store_client.StoreUnavailable("offline")
        response = client.post("/v1/artifacts/distill_many", json=args)
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "store_unavailable"

    with db.conn() as conn:
        assert conn.execute("SELECT count(*) FROM artifacts").fetchone()[0] == 0
    store.artifact_hold.assert_not_awaited()  # No durable references in these producer kinds.


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [None, "unavailable", "capacity", "ambiguous"])
async def test_store_async_result_requires_confirmed_commit(monkeypatch, db, store, failure):
    store.artifact_reserve.return_value = {"id": "art_store_result"}
    target_called = asyncio.Event()
    complete = asyncio.Event()
    server = None

    async def dispatch(self, **kwargs):
        nonlocal server
        server = self
        target_called.set()
        await complete.wait()
        return {"result": {"secret_payload": "only Store keeps this"}}

    async def commit(artifact_id, *, content, title, metadata):
        body = content.encode()
        assert artifact_id == "art_store_result"
        assert title == "Async result for test-agent.work"
        assert metadata["status"] == "ok"
        assert json.loads(content)["result"] == {"secret_payload": "only Store keeps this"}
        digest = hashlib.sha256(body).hexdigest()
        if failure == "capacity":
            raise store_client.StoreCapacity("full")
        if failure == "unavailable":
            store.artifact_metadata.side_effect = store_client.StoreUnavailable("still down")
            raise store_client.StoreUnavailable("commit not confirmed")
        if failure == "ambiguous":
            store.artifact_metadata.return_value = {"id": artifact_id, "sha256": digest, "size_bytes": len(body)}
            raise store_client.StoreUnavailable("lost acknowledgement")
        return {"id": artifact_id, "sha256": digest, "size": len(body)}

    monkeypatch.setattr(BusServer, "_dispatch_resolved_request", dispatch)
    store.artifact_commit.side_effect = commit
    app = create_app(db.db_path, {"artifacts": {"backend": "store", "write_fence": True}})
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    ) as client:
        registered = await client.post("/v1/register", json={"id": "test-agent", "callback": "http://agent", "pid": 0})
        assert registered.status_code == 200
        response = await client.post("/v1/request", json={
            "agent_id": "test-agent", "operation": "work", "async_mode": True, "session_id": "s-1",
        })
        receipt = response.json()
        assert receipt["status"] == "accepted"
        assert receipt["artifact_id"] == "art_store_result"
        await asyncio.wait_for(target_called.wait(), timeout=1)
        store.artifact_reserve.assert_awaited_once()
        reservation = store.artifact_reserve.await_args.kwargs
        assert reservation["idempotency_key"]
        assert reservation["kind"] == "async_request_result"
        assert reservation["session_id"] == "s-1"
        status_path = "/v1/request/art_store_result"
        assert (await client.get(status_path)).json()["status"] == "accepted"
        complete.set()
        await asyncio.wait_for(asyncio.gather(*server._async_request_tasks), timeout=1)
        status = (await client.get(status_path)).json()
        assert status == {
            "artifact_id": "art_store_result",
            "trace_id": receipt["trace_id"],
            "status": "result_delivery_failed" if failure in {"unavailable", "capacity"} else "ok",
            "error_code": f"store_{failure}" if failure in {"unavailable", "capacity"} else None,
        }
        trace = (await client.get(f"/v1/trace/{receipt['trace_id']}")).json()
        assert trace[0]["status"] == status["status"]

    store.artifact_commit.assert_awaited_once()
    if failure in {"unavailable", "ambiguous"}:
        store.artifact_metadata.assert_awaited_once_with("art_store_result")
    else:
        store.artifact_metadata.assert_not_awaited()
    with db.conn() as conn:
        assert conn.execute("SELECT count(*) FROM artifacts").fetchone()[0] == 0


def test_store_async_result_rejects_admission_without_reservation(monkeypatch, db, store):
    store.artifact_reserve.side_effect = store_client.StoreUnavailable("offline")
    dispatch = AsyncMock()
    monkeypatch.setattr(BusServer, "_dispatch_resolved_request", dispatch)
    with TestClient(create_app(db.db_path, {"artifacts": {"backend": "store"}})) as client:
        registered = client.post("/v1/register", json={"id": "test-agent", "callback": "http://agent", "pid": 0})
        assert registered.status_code == 200
        response = client.post("/v1/request", json={
            "agent_id": "test-agent", "operation": "work", "async_mode": True,
        })
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "store_unavailable"
        assert "artifact_id" not in response.json()
    dispatch.assert_not_awaited()
    store.artifact_commit.assert_not_awaited()


def test_interrupted_store_request_status_survives_restart(db, store):
    db.create_async_request("art_interrupted", "trace-interrupted")
    with TestClient(create_app(db.db_path, {"artifacts": {"backend": "store"}})) as client:
        response = client.get("/v1/request/art_interrupted")
        assert response.json()["status"] == "result_delivery_failed"
        assert response.json()["error_code"] == "request_interrupted"
    store.artifact_commit.assert_not_awaited()


@pytest.mark.asyncio
async def test_store_requester_does_not_retry_or_trace_artifact_body(monkeypatch, db):
    app = create_app(db.db_path, {"artifacts": {"backend": "store"}})
    post = AsyncMock(side_effect=httpx.ReadTimeout("response lost"))
    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    ) as client:
        registered = await client.request(
            "POST", "/v1/register", json={"id": "store-primary", "callback": "http://store", "pid": 0},
        )
        assert registered.status_code == 200
        response = await client.request("POST", "/v1/request", json={
            "agent_id": "store-primary", "operation": "artifact_create",
            "args": {"content": "do not duplicate this artifact body", "idempotency_key": "key"},
        })
        assert response.json()["artifacts_backend"] == "store"
        trace = await client.get(f"/v1/trace/{response.json()['trace_id']}")
        assert trace.json()[0]["args"] is None
    post.assert_awaited_once()


@pytest.mark.asyncio
async def test_mcp_store_overflow_creates_canonical_ref(monkeypatch):
    adapter = BusMCPAdapter("http://test")
    result = {"summary": '🌍\\"\\\n' * 12}
    text = json.dumps(result, separators=(",", ":"))
    # Even the compact result fits by itself, but the complete envelope does not.
    assert len(text) < 255
    create = AsyncMock(return_value={
        "result": {"id": "art_store_overflow", "kind": "tool_result",
                   "sha256": "sha", "size_bytes": len(text),
                   "title": '🌍\\"\\\n' * 1000},
    })
    monkeypatch.setattr(adapter, "_async_post", create)
    wire = await adapter._format_tool_result(
        producer="agent", operation="skill", result=result,
        budget=ResponseBudget(max_chars=255), store_backend=True,
    )
    await adapter.aclose()
    assert len(wire.encode("utf-8")) <= 255
    assert json.loads(wire) == {
        "ok": True, "status": "artifact", "omitted": True,
        "refs": [{"type": "artifact", "id": "art_store_overflow"}],
    }
    assert wire.count("art_store_overflow") == 1
    create.assert_awaited_once()
    path, request = create.await_args.args
    assert path == "/v1/request"
    assert request["agent_id"] == "store-primary"
    assert request["operation"] == "artifact_create"
    assert request["response_mode"] == "raw"
    assert request["args"]["content"] == text
    assert request["args"]["idempotency_key"]
    assert "id" not in request["args"]


@pytest.mark.asyncio
@pytest.mark.parametrize("max_chars", [2, 157])
async def test_mcp_store_unavailable_has_bounded_explicit_preview(store, max_chars):
    adapter = BusMCPAdapter("http://test")
    result = '🌍\\"\\\n' * 300
    store.artifact_create.side_effect = store_client.StoreUnavailable("offline")
    wire = await adapter._format_tool_result(
        producer="agent", operation="skill", result=result,
        budget=ResponseBudget(max_chars=max_chars), store_backend=True,
    )
    await adapter.aclose()
    payload = json.loads(wire)
    if max_chars == 2:
        assert payload == {"error": "budget"}
        store.artifact_create.assert_not_awaited()
    else:
        assert len(wire.encode()) <= max_chars
        assert payload["error"] == "store_unavailable"
        assert payload["truncated"] is True
        preview = payload["excerpt"]
        assert preview and result.startswith(preview)
        encoded_next = json.dumps(result[len(preview)], ensure_ascii=True)[1:-1]
        assert len(wire.encode()) + len(encoded_next) > max_chars
        store.artifact_create.assert_awaited_once()
    assert "refs" not in payload


@pytest.mark.asyncio
async def test_mcp_store_overflow_reports_non_outage_error(store):
    adapter = BusMCPAdapter("http://test")
    store.artifact_create.side_effect = store_client.StoreCapacity("full")
    payload = json.loads(await adapter._format_tool_result(
        producer="agent", operation="skill", result={"content": "a" * 300},
        budget=ResponseBudget(max_chars=140), store_backend=True,
    ))
    await adapter.aclose()
    assert payload == {"error": "store_capacity", "truncated": True}
    store.artifact_create.assert_awaited_once()
