from __future__ import annotations

import asyncio
import sys

import httpx
import pytest
from fastapi.testclient import TestClient

from bus import __main__ as bus_cli
from bus.server import BusServer, create_app

_ARTIFACT = {"id": "art_source", "kind": "test", "title": "test", "content": "original text"}
_ADMIN = "/v1/admin/artifacts/write-fence"
_TOKEN_ENV = "KHONLIANG_BUS_ARTIFACT_ADMIN_TOKEN"
_AUTH = {"Authorization": "Bearer operator-token"}


def _assert_fenced(response):
    assert response.status_code == 503
    assert response.json()["error"] == {
        "code": "artifact_writes_fenced",
        "message": "Bus artifact writes are fenced for migration",
    }


def test_startup_config_fence_keeps_reads_and_distillation_cache_hits(db):
    with TestClient(create_app(db.db_path)) as client:
        assert client.post("/v1/artifacts", json=_ARTIFACT).status_code == 200
        cached = client.post("/v1/artifacts/art_source/distill", json={})
        assert cached.status_code == 200

    with TestClient(create_app(db.db_path, {"artifacts": {"write_fence": True}})) as client:
        _assert_fenced(client.post("/v1/artifacts", json={**_ARTIFACT, "id": "art_new"}))
        _assert_fenced(client.post("/v1/artifacts/art_source/distill", json={"cache": False}))
        _assert_fenced(client.post("/v1/artifacts/distill_many", json={"ids": ["art_source"]}))
        _assert_fenced(client.post("/v1/request", json={"operation": "work", "async_mode": True}))
        assert client.post("/v1/artifacts/art_source/distill", json={}).json() == cached.json()
        assert client.get("/v1/artifacts/art_source/content").json()["text"] == _ARTIFACT["content"]
        assert {row["id"] for row in client.get("/v1/artifacts").json()} == {
            "art_source", cached.json()["distilled_artifact"]["id"],
        }


def test_cli_flag_enables_startup_fence(db, monkeypatch):
    async def check_app(app, tcp, uds_path):
        with TestClient(app) as client:
            _assert_fenced(client.post("/v1/artifacts", json=_ARTIFACT))

    monkeypatch.setattr(bus_cli, "_serve", check_app)
    monkeypatch.setattr(sys, "argv", ["bus", "--db", db.db_path, "--no-uds", "--log-dir", "", "--artifact-write-fence"])
    bus_cli.main()


def test_admin_fence_requires_operator_token(db, monkeypatch):
    monkeypatch.delenv(_TOKEN_ENV, raising=False)
    with TestClient(create_app(db.db_path)) as client:
        assert client.post(_ADMIN, headers=_AUTH).status_code == 403
        monkeypatch.setenv(_TOKEN_ENV, "operator-token")
        assert client.post(_ADMIN).status_code == 401
        assert client.post(_ADMIN, headers={"Authorization": "Bearer wrong"}).status_code == 401
        assert client.post("/v1/artifacts", json=_ARTIFACT).status_code == 200
        assert client.post(_ADMIN, headers=_AUTH).json() == {"write_fence": True}
        assert client.post(_ADMIN, headers=_AUTH).json() == {"write_fence": True}
        _assert_fenced(client.post("/v1/artifacts", json={**_ARTIFACT, "id": "art_new"}))
        assert client.get("/v1/artifacts/art_source").status_code == 200


@pytest.mark.asyncio
async def test_admin_fence_waits_for_operator_to_drain_async_requests(db, monkeypatch):
    monkeypatch.setenv(_TOKEN_ENV, "operator-token")
    release = asyncio.Event()
    finished = asyncio.Event()

    async def dispatch(*args, **kwargs):
        await release.wait()
        return {"result": "ok"}

    run = BusServer._run_async_request_task

    async def track_finished(self, **kwargs):
        try:
            await run(self, **kwargs)
        finally:
            finished.set()

    monkeypatch.setattr(BusServer, "_dispatch_resolved_request", dispatch)
    monkeypatch.setattr(BusServer, "_run_async_request_task", track_finished)
    app = create_app(db.db_path)
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    ) as client:
        registered = await client.post("/v1/register", json={
            "id": "test-agent", "callback": "http://test-agent", "pid": 12345,
            "version": "0.1.0", "skills": [],
        })
        assert registered.status_code == 200
        request = {"agent_id": "test-agent", "operation": "work", "async_mode": True}
        accepted = await client.post("/v1/request", json=request)
        assert accepted.json()["status"] == "accepted"
        assert (await client.post(_ADMIN, headers=_AUTH)).status_code == 409
        release.set()
        await asyncio.wait_for(finished.wait(), timeout=2)
        assert (await client.get(f"/v1/artifacts/{accepted.json()['artifact_id']}")).status_code == 200
        assert (await client.post(_ADMIN, headers=_AUTH)).json() == {"write_fence": True}
        _assert_fenced(await client.post("/v1/request", json=request))
