"""Tests for the bus-MCP adapter: tool generation, routing, bus tools."""

from __future__ import annotations

import asyncio
import contextlib
import json

import httpx
import pytest
from fastapi.testclient import TestClient

from bus.mcp_adapter import BusMCPAdapter
from bus.server import create_app
from tests.conftest import AgentTestClient, TEST_BUS_TOKEN


@pytest.fixture
def bus_client(tmp_path):
    """A running bus with test agents registered, accessed via TestClient."""
    app = create_app(db_path=str(tmp_path / "test-bus.db"))
    client = AgentTestClient(app)

    # Register two agents with skills
    client.post("/v1/register", json={
        "id": "researcher-primary",
        "callback": "http://localhost:9001",
        "pid": 1,
        "version": "0.6.4",
        "skills": [
            {"name": "find_papers", "description": "Search for papers"},
            {"name": "synergize", "description": "Classify concepts"},
        ],
    })
    client.post("/v1/register", json={
        "id": "developer-primary",
        "callback": "http://localhost:9002",
        "pid": 2,
        "version": "0.1.0",
        "skills": [
            {"name": "read_spec", "description": "Parse a spec file"},
        ],
        "collaborations": [{
            "name": "evaluate_spec",
            "description": "Evaluate spec against corpus",
            "requires": {"researcher": ">=0.5.0"},
            "steps": [
                {"call": "developer.read_spec"},
                {"call": "researcher.find_papers"},
            ],
        }],
    })

    return client


# httpx AsyncClients created during wiring are closed here at test teardown so
# they don't leak sockets / emit ResourceWarning (the adapter's __init__ clients
# we replace are also registered for closing).
_async_clients_to_close: list[httpx.AsyncClient] = []


@pytest.fixture(autouse=True)
async def _close_wired_async_clients():
    # Async fixture (asyncio_mode=auto) so teardown can `await aclose()` in the
    # running loop — works for both sync tests and the module's async tests,
    # unlike asyncio.run(), which raises inside an already-running loop.
    yield
    while _async_clients_to_close:
        client = _async_clients_to_close.pop()
        with contextlib.suppress(Exception):
            await client.aclose()


def _wire_http(a: BusMCPAdapter, bus_client: TestClient) -> None:
    """Route the adapter's sync AND async HTTP clients at the in-process test
    app. refresh_skills uses the async client (fr_khonliang-bus_f01ee092), so
    overriding only ``_http`` is no longer enough. Closes/registers the real
    clients we replace so nothing leaks."""
    a._http.close()  # real sync client being replaced (close is sync, safe)
    _async_clients_to_close.append(a._async_http)  # real async client we replace
    a._http = bus_client
    a._async_http = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=bus_client.app),
        base_url="http://testserver",
        timeout=httpx.Timeout(a.default_timeout_s),  # match production config
    )
    _async_clients_to_close.append(a._async_http)


@pytest.fixture
def adapter(bus_client, tmp_path):
    """An adapter pointing at the test bus."""
    # The adapter uses httpx clients directly against the bus URL.
    # For testing, we monkey-patch them to route through the in-process app.
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    return a


def test_build_registers_bus_tools(adapter):
    mcp = adapter.build()
    tools = asyncio.run(mcp.list_tools())
    tool_names = {t.name for t in tools}

    # Bus management tools. The seven read-side ``bus_artifact_*``
    # tools (list/metadata/head/tail/get/grep/excerpt) were retired
    # with khonliang-store Phase 4c — operators reach the same data
    # via ``store-primary.artifact_*`` skills now. Distill tools
    # remain because store doesn't have an equivalent yet.
    for bus_tool in (
        "bus_services", "bus_status", "bus_matrix", "bus_flows",
        "bus_topics", "bus_welcome",
        "bus_trace", "bus_skills", "bus_feedback",
        "bus_artifact_distill", "bus_artifact_distill_many",
        "bus_start_agent", "bus_stop_agent", "bus_restart_agent",
        "bus_refresh_skills", "bus_force_resync",
    ):
        assert bus_tool in tool_names, f"missing bus tool: {bus_tool}"

    # Lock the deprecation in: the retired tools must NOT be
    # registered. A regression that re-adds one of them needs to
    # also touch this list, which forces the conversation about
    # whether the deprecation is being walked back intentionally.
    for retired_tool in (
        "bus_artifact_list", "bus_artifact_metadata",
        "bus_artifact_head", "bus_artifact_tail",
        "bus_artifact_get", "bus_artifact_grep",
        "bus_artifact_excerpt",
    ):
        assert retired_tool not in tool_names, (
            f"deprecated bus tool {retired_tool!r} reappeared in the registry"
        )


def test_build_registers_skill_tools(adapter):
    mcp = adapter.build()
    tools = asyncio.run(mcp.list_tools())
    tool_names = {t.name for t in tools}

    # Agent skill tools (namespaced by agent_id)
    assert "researcher-primary.find_papers" in tool_names
    assert "researcher-primary.synergize" in tool_names
    assert "developer-primary.read_spec" in tool_names


def test_build_registers_flow_tools(adapter):
    mcp = adapter.build()
    tools = asyncio.run(mcp.list_tools())
    tool_names = {t.name for t in tools}

    # Collaborative flow tool
    assert "evaluate_spec" in tool_names


def test_bus_artifact_distill_tool_exposes_cache_args(adapter):
    """MCP callers must be able to set cache + cache_ttl_seconds on bus_artifact_distill."""
    mcp = adapter.build()
    tools = asyncio.run(mcp.list_tools())
    distill_tools = [t for t in tools if t.name == "bus_artifact_distill"]
    assert distill_tools, "expected bus_artifact_distill to be registered"
    props = distill_tools[0].inputSchema.get("properties", {})
    for arg in ("cache", "cache_ttl_seconds"):
        assert arg in props, (
            f"{arg} missing from bus_artifact_distill schema: {sorted(props)}"
        )


def test_bus_artifact_distill_tool_forwards_cache_args(adapter):
    """The tool must actually forward cache + cache_ttl_seconds in the POST body, not just accept them.

    A regression that drops them from the request payload while keeping
    them in the function signature would silently break MCP callers; the
    schema-presence assertion above wouldn't catch it.
    """
    captured: dict = {}

    async def fake_post(path, body, http_timeout=None):
        captured["path"] = path
        captured["body"] = body
        return {"ok": True}

    adapter._async_post = fake_post  # type: ignore[assignment]
    mcp = adapter.build()

    asyncio.run(
        mcp.call_tool(
            "bus_artifact_distill",
            {
                "id": "art_xyz",
                "mode": "brief",
                "purpose": "docs",
                "max_chars": 1000,
                "cache": False,
                "cache_ttl_seconds": 3600,
            },
        )
    )

    assert captured["path"] == "/v1/artifacts/art_xyz/distill"
    assert captured["body"]["cache"] is False
    assert captured["body"]["cache_ttl_seconds"] == 3600
    assert captured["body"]["mode"] == "brief"
    assert captured["body"]["purpose"] == "docs"
    assert captured["body"]["max_chars"] == 1000


def test_total_tool_count(adapter, tmp_path):
    """Registering agents adds exactly one tool per skill + per flow on top of
    the built-in bus tools.

    Asserted as a dynamic delta against the built-in surface (derived from an
    adapter pointed at an empty bus) rather than a hardcoded total, so adding
    or removing a built-in tool flows through automatically — no magic number
    to bump here or in the startup log.
    """
    names = {t.name for t in asyncio.run(adapter.build().list_tools())}

    # Baseline: an adapter pointed at a bus with NO registered agents exposes
    # only the built-in bus tools. This is the single source of truth for the
    # built-in surface; the populated adapter must equal it plus the fixture's
    # dynamically-registered skills/flows.
    empty_app = create_app(db_path=str(tmp_path / "empty-bus.db"))
    empty = BusMCPAdapter("http://testserver")
    _wire_http(empty, TestClient(empty_app))
    builtin = {t.name for t in asyncio.run(empty.build().list_tools())}

    # The `adapter` fixture registers 3 agent skills + 1 collaboration flow.
    dynamic_expected = {
        "researcher-primary.find_papers",
        "researcher-primary.synergize",
        "developer-primary.read_spec",
        "evaluate_spec",
    }
    assert names == builtin | dynamic_expected, (
        f"unexpected tool set delta: "
        f"missing={(builtin | dynamic_expected) - names}, extra={names - (builtin | dynamic_expected)}"
    )

    # Spot-check load-bearing built-in names so a rename / replacement can't
    # slip through the set comparison unnoticed (per Copilot R3 on PR #34).
    expected_named = {
        "bus_services", "bus_status", "bus_matrix", "bus_flows",
        "bus_skills", "bus_topics", "bus_agent_provenance", "bus_diagnose",
        "bus_welcome",
    }
    assert expected_named.issubset(builtin), (
        f"missing required built-in tool names: {expected_named - builtin}"
    )


def test_bus_agent_provenance_tool_present_and_callable(adapter):
    """``bus_agent_provenance`` is the user-facing MCP face of
    fr_khonliang-bus_aa096048's Tier 1 primitive. The aggregate
    tool-count test can't catch a rename — assert presence by name
    and exercise the formatted output for an unknown agent.
    """
    mcp = adapter.build()
    tools = asyncio.run(mcp.list_tools())
    matches = [t for t in tools if t.name == "bus_agent_provenance"]
    assert len(matches) == 1, "bus_agent_provenance not registered"
    tool = matches[0]
    # Smoke test the description (closes Copilot's "ideally exercise
    # its formatted output" ask in a way that doesn't depend on
    # full-app integration — the route formatting is tested
    # end-to-end in tests/test_agent_provenance.py).
    assert tool.description, "bus_agent_provenance is missing a description"
    # Description should mention the core concept (canonical-vs-ad-hoc /
    # registration / install — at least one) so an LLM caller knows what
    # the tool does without reading source.
    desc_lower = tool.description.lower()
    assert any(
        kw in desc_lower for kw in ("canonical", "ad-hoc", "adhoc", "install")
    ), f"description missing core concept: {tool.description[:200]!r}"
    # Schema accepts an agent_id arg (string).
    schema = tool.inputSchema
    assert "agent_id" in schema.get("properties", {})


def test_bus_diagnose_tool_present_and_callable(adapter):
    """``bus_diagnose`` is the user-facing MCP face of
    fr_khonliang-bus_8fe376c7's v1 primitive (structured per-agent
    failure-mode probe). Parallel structure to the agent_provenance
    test so a rename gets caught at the name level, not just the
    aggregate count."""
    mcp = adapter.build()
    tools = asyncio.run(mcp.list_tools())
    matches = [t for t in tools if t.name == "bus_diagnose"]
    assert len(matches) == 1, "bus_diagnose not registered"
    tool = matches[0]
    assert tool.description, "bus_diagnose is missing a description"
    desc_lower = tool.description.lower()
    # Description should mention the core concepts so an LLM caller
    # knows when to invoke it.
    assert any(
        kw in desc_lower for kw in ("crashed", "wedged", "verdict", "diagnose", "probe")
    ), f"description missing core concept: {tool.description[:200]!r}"
    schema = tool.inputSchema
    assert "agent_id" in schema.get("properties", {})
    assert "detail" in schema.get("properties", {})


def test_bus_welcome_tool_present_and_callable(adapter):
    """``bus_welcome`` is the user-facing MCP face of
    fr_khonliang-bus_37498850 — the one-call cold-start discovery
    super-skill. Parallel structure to the agent_provenance and
    bus_diagnose presence tests so a rename gets caught at the name
    level, not just the aggregate count."""
    mcp = adapter.build()
    tools = asyncio.run(mcp.list_tools())
    matches = [t for t in tools if t.name == "bus_welcome"]
    assert len(matches) == 1, "bus_welcome not registered"
    tool = matches[0]
    assert tool.description, "bus_welcome is missing a description"
    desc_lower = tool.description.lower()
    # Description should mention core concepts a cold-start caller
    # cares about: platform / agents / cold-start orientation.
    assert any(
        kw in desc_lower
        for kw in ("cold-start", "platform", "agents", "discovery", "welcome")
    ), f"description missing core concept: {tool.description[:200]!r}"
    schema = tool.inputSchema
    assert "detail" in schema.get("properties", {})


def test_bus_services_tool(adapter):
    mcp = adapter.build()
    result = asyncio.run(mcp.call_tool("bus_services", {}))
    text = _extract_text(result)
    assert "researcher-primary" in text
    assert "developer-primary" in text


def test_bus_status_tool(adapter):
    mcp = adapter.build()
    result = asyncio.run(mcp.call_tool("bus_status", {}))
    text = _extract_text(result)
    assert "agents: 2" in text
    assert "skills: 3" in text


def test_bus_matrix_tool(adapter):
    mcp = adapter.build()
    result = asyncio.run(mcp.call_tool("bus_matrix", {}))
    text = _extract_text(result)
    assert "researcher-primary" in text
    assert "developer-primary" in text
    assert "evaluate_spec" in text


def test_bus_flows_tool(adapter):
    mcp = adapter.build()
    result = asyncio.run(mcp.call_tool("bus_flows", {}))
    text = _extract_text(result)
    assert "evaluate_spec" in text
    assert "AVAILABLE" in text


def test_bus_skills_tool(adapter):
    mcp = adapter.build()
    result = asyncio.run(mcp.call_tool("bus_skills", {}))
    text = _extract_text(result)
    assert "find_papers" in text
    assert "read_spec" in text


def test_bus_topics_tool_empty_message_when_prefix_matches_nothing(bus_client):
    """The bus_client fixture registers test agents which fire
    ``bus.registry_changed`` at fixture time, so a true empty bus is
    not reachable from this test. Instead, exercise the empty path
    via a prefix filter that matches nothing — same code path."""
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    mcp = a.build()
    result = asyncio.run(mcp.call_tool("bus_topics", {"prefix": "no.such.prefix."}))
    text = _extract_text(result)
    assert "no topics" in text
    assert "no.such.prefix." in text  # mention shows the unmatched filter


def test_bus_topics_tool_lists_published(bus_client):
    bus_client.post("/v1/publish", json={
        "topic": "github.pull_request_review.submitted",
        "payload": {"pr": 7},
        "source": "github-webhook",
    })
    bus_client.post("/v1/publish", json={
        "topic": "pr.review",
        "payload": {"pr": 7},
        "source": "watch_pr_fleet",
    })
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    mcp = a.build()
    result = asyncio.run(mcp.call_tool("bus_topics", {}))
    text = _extract_text(result)
    assert "github.pull_request_review.submitted" in text
    assert "github-webhook" in text
    assert "pr.review" in text
    # Counts surface in the per-topic line so a session can spot
    # high-volume topics at a glance.
    assert "n=1" in text


def test_bus_topics_tool_prefix_filter(bus_client):
    bus_client.post("/v1/publish", json={"topic": "github.push", "payload": {}, "source": "github-webhook"})
    bus_client.post("/v1/publish", json={"topic": "pr.review", "payload": {}, "source": "watch_pr_fleet"})
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    mcp = a.build()
    result = asyncio.run(mcp.call_tool("bus_topics", {"prefix": "github."}))
    text = _extract_text(result)
    assert "github.push" in text
    assert "pr.review" not in text


def test_artifact_tail_http_route_still_serves(bus_client):
    """The MCP-side ``bus_artifact_tail`` tool was retired with
    khonliang-store Phase 4c, but the underlying
    ``/v1/artifacts/<id>/tail`` HTTP route stays reachable
    because :class:`khonliang_store.artifacts.BusBackedArtifactStore`
    uses it as the read fallback inside the store agent's
    composite backend. Verify the HTTP surface still answers
    correctly so the composite read path doesn't regress.
    """
    create_resp = bus_client.post("/v1/artifacts", json={
        "kind": "pytest_log",
        "title": "pytest",
        "content": "\n".join(f"line {i}" for i in range(20)),
        "producer": "test",
    })
    # Assert the POST succeeded before reading the body so a
    # future validation change shows up as a clear status-code
    # mismatch rather than a confusing KeyError on ``created["id"]``.
    assert create_resp.status_code == 200, (
        f"artifact create returned {create_resp.status_code}: "
        f"{create_resp.text}"
    )
    created = create_resp.json()
    assert "id" in created, f"artifact create response missing 'id': {created}"

    resp = bus_client.get(
        f"/v1/artifacts/{created['id']}/tail",
        params={"lines": 2, "max_chars": 100},
    )
    assert resp.status_code == 200
    payload = resp.json()
    assert "line 18" in payload["text"]
    assert "line 19" in payload["text"]
    assert payload["artifact"]["kind"] == "pytest_log"


def test_bus_feedback_tool(bus_client):
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    posted = bus_client.post("/v1/feedback", json={
        "agent_id": "developer-primary",
        "kind": "friction",
        "operation": "next_work_unit",
        "category": "format",
        "severity": "medium",
        "message": "JSON string had to be unwrapped client-side",
        "suggestion": "Return parsed envelope content",
    })
    assert posted.status_code == 200

    mcp = a.build()
    result = asyncio.run(mcp.call_tool(
        "bus_feedback",
        {"agent_id": "developer-primary", "kind": "friction"},
    ))
    payload = json.loads(_extract_text(result))
    assert len(payload) == 1
    assert payload[0]["category"] == "format"
    assert payload[0]["message"] == "JSON string had to be unwrapped client-side"


def test_skill_proxy_returns_response_envelope(adapter):
    async def mock_request(agent_id, operation, args, timeout=None):
        assert agent_id == "researcher-primary"
        assert operation == "find_papers"
        assert args == {"query": "context budgets"}
        return {"result": "Found 3 papers\nUse artifact-backed responses."}

    adapter._async_request = mock_request
    mcp = adapter.build()
    result = asyncio.run(mcp.call_tool(
        "researcher-primary.find_papers",
        {"args": json.dumps({"query": "context budgets"})},
    ))
    payload = json.loads(_extract_text(result))
    assert payload["ok"] is True
    assert payload["status"] == "ok"
    assert payload["summary"].startswith("researcher-primary.find_papers:")
    assert payload["content"] == "Found 3 papers\nUse artifact-backed responses."
    assert payload["artifact_ids"] == []
    assert payload["omitted"] is False


def test_bus_learnings_save_and_list(adapter):
    """bus_learnings_save persists (source=operator) and bus_learnings_list
    reads it back (fr_khonliang-bus_ffd4cf00)."""
    mcp = adapter.build()
    save = asyncio.run(mcp.call_tool("bus_learnings_save", {
        "agent_type": "researcher", "role": "summarizer",
        "model": "qwen2.5:7b", "learning": "truncate to 12K", "confidence": 0.9,
    }))
    assert json.loads(_extract_text(save))["status"] == "saved"

    listed = asyncio.run(mcp.call_tool("bus_learnings_list", {"agent_type": "researcher"}))
    rows = json.loads(_extract_text(listed))
    assert rows[0]["learning"] == "truncate to 12K"
    assert rows[0]["source"] == "operator"


def test_skill_proxy_structured_result_not_fragmented(adapter):
    """A skill returning a dict/list must arrive as structured content, not a
    JSON object chopped into per-line findings (fr_khonliang-bus_c989e906)."""
    obj = {"count": 3, "papers": ["a", "b", "c"]}

    async def mock_request(agent_id, operation, args, timeout=None):
        return {"result": obj}

    adapter._async_request = mock_request
    mcp = adapter.build()
    result = asyncio.run(mcp.call_tool(
        "researcher-primary.find_papers",
        {"args": json.dumps({})},
    ))
    payload = json.loads(_extract_text(result))
    assert payload["findings"] == []       # not fragmented
    assert payload["content"] == obj       # structure preserved
    assert "object with 2 field" in payload["summary"]


def test_skill_proxy_stores_large_result_as_artifact(bus_client):
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    large = "\n".join(f"FAILED test_{i}: AssertionError details" for i in range(1000))

    async def mock_request(agent_id, operation, args, timeout=None):
        assert "_response_budget_chars" not in args
        return {"result": large}

    async def mock_post(path, body, http_timeout=None):
        assert path == "/v1/artifacts"
        response = bus_client.post(path, json=body)
        assert response.status_code == 200
        return response.json()

    a._async_request = mock_request
    a._async_post = mock_post
    mcp = a.build()
    result = asyncio.run(mcp.call_tool(
        "developer-primary.read_spec",
        {"args": json.dumps({"_response_budget_chars": 1200})},
    ))
    text = _extract_text(result)
    payload = json.loads(text)
    assert len(text) < 4000
    assert payload["omitted"] is True
    assert payload["truncated"] is True
    assert payload["metrics"]["raw_chars"] == len(large)
    assert payload["metrics"]["inline_budget_chars"] == 1200
    assert payload["artifact_ids"]
    assert "FAILED test_999" not in text

    artifact = bus_client.get(f"/v1/artifacts/{payload['artifact_ids'][0]}").json()
    assert artifact["kind"] == "tool_result"
    assert artifact["producer"] == "developer-primary"
    assert artifact["size_bytes"] == len(large.encode("utf-8"))


def test_flow_proxy_stores_large_result_as_artifact(bus_client):
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    large = {"stdout": "\n".join(f"+ changed line {i}" for i in range(800))}

    async def mock_post(path, body, http_timeout=None):
        if path == "/v1/flow":
            assert body["args"] == {"path": "/tmp/spec.md"}
            return {"result": large}
        if path == "/v1/artifacts":
            response = bus_client.post(path, json=body)
            assert response.status_code == 200
            return response.json()
        raise AssertionError(path)

    a._async_post = mock_post
    mcp = a.build()
    result = asyncio.run(mcp.call_tool(
        "evaluate_spec",
        {"args": json.dumps({"path": "/tmp/spec.md", "_response_budget_chars": 1000})},
    ))
    text = _extract_text(result)
    payload = json.loads(text)
    assert len(text) < 4000
    assert payload["summary"].startswith("flow.evaluate_spec:")
    assert payload["artifact_ids"]
    assert payload["refs"][0]["kind"] == "tool_result"


def test_bus_trace_tool_empty(adapter):
    mcp = adapter.build()
    result = asyncio.run(mcp.call_tool("bus_trace", {"trace_id": "nonexistent"}))
    text = _extract_text(result)
    assert "no trace" in text


def test_bus_wait_for_event_tool_registered(adapter):
    mcp = adapter.build()
    tools = asyncio.run(mcp.list_tools())
    assert "bus_wait_for_event" in {t.name for t in tools}


def test_bus_wait_for_event_tool_formats_event(adapter):
    """When the bus returns a matched event, the tool formats it for Claude."""
    async def mock_post(path, body, http_timeout=None):
        assert path == "/v1/wait"
        return {
            "status": "matched",
            "subscriber_id": "claude-mcp",
            "event": {
                "id": 42,
                "topic": "pr.review",
                "source": "github-webhook",
                "created_at": "2026-04-12T10:00:00",
                "payload": {"pr": 123, "action": "opened"},
            },
        }
    adapter._async_post = mock_post

    mcp = adapter.build()
    result = asyncio.run(mcp.call_tool(
        "bus_wait_for_event",
        {"topics": "pr.review,pr.merge", "timeout": 1.0},
    ))
    text = _extract_text(result)
    assert "pr.review" in text
    assert "github-webhook" in text
    assert "id=42" in text


def test_bus_wait_for_event_tool_formats_timeout(adapter):
    async def mock_post(path, body, http_timeout=None):
        return {"status": "timeout", "event": None, "subscriber_id": "claude-mcp"}
    adapter._async_post = mock_post

    mcp = adapter.build()
    result = asyncio.run(mcp.call_tool(
        "bus_wait_for_event",
        {"topics": "nothing", "timeout": 0.5},
    ))
    text = _extract_text(result)
    assert "timeout" in text.lower()


# -- lifecycle tools --
#
# These mock _async_post so the tests stay focused on tool-layer behavior
# (formatting, error handling) rather than re-covering the HTTP plumbing
# which tests/test_lifecycle.py already verifies.

def _stub_async_post(adapter, response: dict) -> list[tuple[str, dict]]:
    """Replace adapter._async_post with a stub; returns a call-log list."""
    calls: list[tuple[str, dict]] = []

    async def _stub(
        path: str, body: dict, http_timeout: float | None = None, headers: dict | None = None
    ) -> dict:
        calls.append((path, body))
        return response

    adapter._async_post = _stub
    return calls


def test_bus_start_agent_success(adapter):
    mcp = adapter.build()
    calls = _stub_async_post(
        adapter, {"id": "dev-researcher", "pid": 4242, "status": "started"}
    )
    result = asyncio.run(mcp.call_tool("bus_start_agent", {"agent_id": "dev-researcher"}))
    text = _extract_text(result)
    assert text.strip() == "dev-researcher: start started pid=4242"
    assert calls == [("/v1/install/dev-researcher/start", {})]


def test_bus_start_agent_already_running(adapter):
    mcp = adapter.build()
    _stub_async_post(adapter, {"id": "dev-researcher", "status": "already_running"})
    result = asyncio.run(mcp.call_tool("bus_start_agent", {"agent_id": "dev-researcher"}))
    text = _extract_text(result)
    assert text.strip() == "dev-researcher: start already_running"


def test_bus_start_agent_not_installed(adapter):
    mcp = adapter.build()
    _stub_async_post(adapter, {"id": "ghost", "error": "not installed"})
    result = asyncio.run(mcp.call_tool("bus_start_agent", {"agent_id": "ghost"}))
    text = _extract_text(result)
    assert text.strip() == "ghost: start not installed"


def test_bus_start_agent_bus_reported_spawn_error(adapter):
    """Bus-side spawn failure: response has id + error (not a transport error)."""
    mcp = adapter.build()
    _stub_async_post(adapter, {"id": "dev-researcher", "error": "command not found"})
    result = asyncio.run(mcp.call_tool("bus_start_agent", {"agent_id": "dev-researcher"}))
    text = _extract_text(result)
    assert text.strip() == "dev-researcher: start error: command not found"


def test_bus_stop_agent(adapter):
    mcp = adapter.build()
    calls = _stub_async_post(adapter, {"id": "dev-researcher", "status": "stopped"})
    result = asyncio.run(mcp.call_tool("bus_stop_agent", {"agent_id": "dev-researcher"}))
    text = _extract_text(result)
    assert text.strip() == "dev-researcher: stop stopped"
    assert calls == [("/v1/install/dev-researcher/stop", {})]


def test_bus_restart_agent(adapter):
    mcp = adapter.build()
    calls = _stub_async_post(
        adapter, {"id": "dev-researcher", "pid": 9999, "status": "started"}
    )
    result = asyncio.run(mcp.call_tool("bus_restart_agent", {"agent_id": "dev-researcher"}))
    text = _extract_text(result)
    assert text.strip() == "dev-researcher: restart started pid=9999"
    assert calls == [("/v1/install/dev-researcher/restart", {})]


# bug_khonliang-bus_bd5d7d30: the lifecycle tools over real HTTP against a bus
# that requires its token.

def _token_bus_adapter(tmp_path, bus_token: str | None) -> BusMCPAdapter:
    app = create_app(db_path=str(tmp_path / "token-bus.db"), bus_token=TEST_BUS_TOKEN,
                     control_token="test-mcp-control")
    client = AgentTestClient(app)
    client.post("/v1/install", headers={"Authorization": f"Bearer {TEST_BUS_TOKEN}"}, json={
        "id": "installed-for-mcp",
        "agent_type": "test",
        "command": "unused",
        "args": [],
    }).raise_for_status()
    a = BusMCPAdapter("http://testserver", bus_token=bus_token)
    _wire_http(a, client)
    return a


@pytest.mark.parametrize("tool,op", [
    ("bus_start_agent", "start"),
    ("bus_stop_agent", "stop"),
    ("bus_restart_agent", "restart"),
])
def test_lifecycle_tools_without_token_report_401(tmp_path, tool, op):
    mcp = _token_bus_adapter(tmp_path, None).build()
    text = _extract_text(asyncio.run(mcp.call_tool(tool, {"agent_id": "ghost"})))
    assert text.strip() == f"error[{op}]: bus token required (Authorization: Bearer <token>)"


def test_lifecycle_tools_with_control_token_reach_bus(tmp_path):
    mcp = _token_bus_adapter(tmp_path, "test-mcp-control").build()
    text = _extract_text(asyncio.run(mcp.call_tool("bus_stop_agent", {"agent_id": "installed-for-mcp"})))
    assert text.strip() == "installed-for-mcp: stop stopped"


@pytest.mark.parametrize("control_token", [None, TEST_BUS_TOKEN])
def test_lifecycle_overrides_origin_bearer(tmp_path, monkeypatch, control_token):
    path = tmp_path / "mcp.token"
    path.write_text("mcp-origin-credential\n")
    monkeypatch.setenv("KHONLIANG_BUS_ORIGIN_TOKEN_FILE", str(path))
    seen: list[tuple[str, str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.url.path, request.headers.get("authorization")))
        if request.url.path.startswith("/v1/install/"):
            return httpx.Response(200, json={"id": "ghost", "status": "stopped"})
        if request.url.path == "/v1/request":
            return httpx.Response(200, json={"result": "ok"})
        return httpx.Response(200, json=[])

    sync_client, async_client = httpx.Client, httpx.AsyncClient
    transport = httpx.MockTransport(handler)
    with monkeypatch.context() as patch:
        patch.setattr(httpx, "Client", lambda **kw: sync_client(transport=transport, **kw))
        patch.setattr(httpx, "AsyncClient", lambda **kw: async_client(transport=transport, **kw))
        a = BusMCPAdapter("http://testserver", bus_token=control_token)
    _async_clients_to_close.append(a._async_http)
    try:
        mcp = a.build()
        text = _extract_text(asyncio.run(mcp.call_tool("bus_stop_agent", {"agent_id": "ghost"})))
        assert text.strip() == "ghost: stop stopped"
        assert asyncio.run(a._async_request("ghost", "ping", {})) == {"result": "ok"}
        control_header = f"Bearer {control_token}" if control_token else ""
        assert [auth for route, auth in seen if route.startswith("/v1/install/")] == [control_header]
        assert all(auth == "Bearer mcp-origin-credential" for route, auth in seen if not route.startswith("/v1/install/"))
    finally:
        a._http.close()


def test_adapter_ignores_ambient_proxy(monkeypatch):
    """The bus token must never be handed to an HTTP(S)_PROXY."""
    monkeypatch.setenv("HTTP_PROXY", "http://proxy.invalid:3128")
    monkeypatch.setenv("NO_PROXY", "")
    a = BusMCPAdapter("http://127.0.0.1:8788", bus_token=TEST_BUS_TOKEN)
    try:
        assert not a._async_http._mounts and not a._http._mounts
    finally:
        a._http.close()
        _async_clients_to_close.append(a._async_http)


@pytest.mark.parametrize("addr,local", [
    ("unix:///tmp/bus.sock", True),
    ("http://localhost:8788", True),
    ("http://127.0.0.1:8788", True),
    ("http://[::1]:8788", True),
    ("http://tolltop.example:8788", False),
    ("http://100.64.0.7:8788", False),
])
def test_default_token_only_for_local_bus(addr, local):
    from bus.mcp_adapter import _is_local_bus
    assert _is_local_bus(addr) is local


def test_bus_lifecycle_transport_error(adapter):
    mcp = adapter.build()
    _stub_async_post(adapter, {"error": "connection refused"})
    result = asyncio.run(mcp.call_tool("bus_start_agent", {"agent_id": "x"}))
    text = _extract_text(result)
    assert text.strip() == "error[start]: connection refused"


# -- dynamic skill refresh --
#
# When an agent reloads with new or different skills, the adapter's
# per-skill tool registry must reconcile automatically. Previously these
# were registered once at build() time, so new skills stayed invisible to
# MCP clients until the bus restarted. refresh_skills() closes that gap.


def test_build_registers_bus_refresh_skills_tool(adapter):
    mcp = adapter.build()
    tools = asyncio.run(mcp.list_tools())
    names = {t.name for t in tools}
    assert "bus_refresh_skills" in names


def test_refresh_skills_adds_new_skill_after_agent_reload(bus_client):
    """An agent registering a new skill after build() becomes callable post-refresh."""
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    a.build()
    # Baseline skill count
    baseline = asyncio.run(a.mcp.list_tools())
    assert "researcher-primary.new_skill" not in {t.name for t in baseline}

    # Agent re-registers with an added skill (simulates an in-place reload)
    bus_client.post("/v1/register", json={
        "id": "researcher-primary",
        "callback": "http://localhost:9001",
        "pid": 1,
        "version": "0.7.0",
        "skills": [
            {"name": "find_papers", "description": "Search for papers"},
            {"name": "synergize", "description": "Classify concepts"},
            {"name": "new_skill", "description": "Added during this test"},
        ],
    })

    diff = asyncio.run(a.refresh_skills())
    assert "researcher-primary.new_skill" in diff["added"]
    after = asyncio.run(a.mcp.list_tools())
    assert "researcher-primary.new_skill" in {t.name for t in after}


def test_refresh_skills_removes_tool_when_agent_deregisters(bus_client):
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    a.build()
    assert "developer-primary.read_spec" in {
        t.name for t in asyncio.run(a.mcp.list_tools())
    }

    # Deregister the agent — bus drops its skills from /v1/services
    bus_client.post("/v1/deregister", json={"id": "developer-primary"})

    diff = asyncio.run(a.refresh_skills())
    assert "developer-primary.read_spec" in diff["removed"]
    after = {t.name for t in asyncio.run(a.mcp.list_tools())}
    assert "developer-primary.read_spec" not in after


def test_refresh_skills_idempotent_with_no_changes(bus_client):
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    a.build()
    diff = asyncio.run(a.refresh_skills())
    # Initial build already registered the live skills; no-op on second pass.
    assert diff == {"added": [], "removed": []}


def test_refresh_skills_preserves_bus_and_flow_tools(bus_client):
    """Reconciliation only touches skill tools, not bus_* or flow tools."""
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    a.build()
    bus_client.post("/v1/deregister", json={"id": "researcher-primary"})
    bus_client.post("/v1/deregister", json={"id": "developer-primary"})

    diff = asyncio.run(a.refresh_skills())
    # All per-skill tools should disappear; bus_* and flow tool remain registered.
    names = {t.name for t in asyncio.run(a.mcp.list_tools())}
    assert "bus_services" in names
    assert "bus_start_agent" in names
    assert "bus_refresh_skills" in names
    assert "researcher-primary.find_papers" not in names
    assert "developer-primary.read_spec" not in names
    # Removals should list each deregistered skill
    assert "researcher-primary.find_papers" in diff["removed"]
    assert "developer-primary.read_spec" in diff["removed"]


def test_refresh_skills_does_not_remove_dotted_flow_tool(bus_client):
    """A collaborative flow named with a dot must not be misread as an
    ``agent_id.skill`` tool and removed by reconciliation
    (fr_khonliang-bus_f01ee092 — type-based, not name-pattern, disambiguation)."""
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    a.build()
    a._register_one_flow({"name": "evaluate_spec.v2", "description": "dotted flow"})
    assert "evaluate_spec.v2" in a._flow_tools

    diff = asyncio.run(a.refresh_skills())

    assert "evaluate_spec.v2" not in diff["removed"]
    assert "evaluate_spec.v2" in {t.name for t in asyncio.run(a.mcp.list_tools())}


def test_refresh_skills_noop_when_fetch_fails(bus_client, monkeypatch):
    """A transient /v1/services fetch failure must NOT wipe the skill registry —
    None (failure) is distinct from [] (no agents)."""
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    a.build()
    before = {t.name for t in asyncio.run(a.mcp.list_tools())}

    async def _fail(path, params=None):
        return None

    monkeypatch.setattr(a, "_async_get", _fail)
    diff = asyncio.run(a.refresh_skills())

    assert diff == {"added": [], "removed": []}
    assert {t.name for t in asyncio.run(a.mcp.list_tools())} == before  # nothing wiped


def test_bus_refresh_skills_tool_reports_no_changes(adapter):
    mcp = adapter.build()
    result = asyncio.run(mcp.call_tool("bus_refresh_skills", {}))
    text = _extract_text(result)
    assert text.strip() == "no changes"


def test_bus_refresh_skills_tool_reports_added(bus_client):
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    mcp = a.build()
    bus_client.post("/v1/register", json={
        "id": "researcher-primary",
        "callback": "http://localhost:9001",
        "pid": 1,
        "version": "0.7.0",
        "skills": [
            {"name": "find_papers", "description": "Search for papers"},
            {"name": "synergize", "description": "Classify concepts"},
            {"name": "brand_new", "description": "Freshly added"},
        ],
    })
    result = asyncio.run(mcp.call_tool("bus_refresh_skills", {}))
    text = _extract_text(result)
    assert "brand_new" in text
    assert "+1" in text


class _StubSession:
    """Tracks send_tool_list_changed calls for notification tests."""
    def __init__(self):
        self.notify_calls = 0

    async def send_tool_list_changed(self):
        self.notify_calls += 1


@pytest.mark.asyncio
async def test_notify_list_changed_fires_when_ctx_provided(adapter):
    adapter.build()
    session = _StubSession()

    class _Ctx:
        def __init__(self, sess):
            self.session = sess

    ctx = _Ctx(session)
    await adapter._notify_list_changed(ctx)
    assert session.notify_calls == 1


@pytest.mark.asyncio
async def test_notify_list_changed_tolerates_missing_method(adapter):
    """Older MCP library versions may lack send_tool_list_changed — never crash."""
    adapter.build()

    class _OldSession:
        pass

    class _Ctx:
        def __init__(self):
            self.session = _OldSession()

    # Should not raise
    await adapter._notify_list_changed(_Ctx())


def _extract_text(result) -> str:
    if isinstance(result, tuple) and len(result) == 2:
        meta = result[1]
        if isinstance(meta, dict) and "result" in meta:
            return str(meta["result"])
    if isinstance(result, list) and result:
        first = result[0]
        if hasattr(first, "text"):
            return first.text
    return str(result)


# -- bus_force_resync (fr_khonliang-bus_20f98355) --


def test_resync_agent_adds_and_scopes_to_one_agent(bus_client):
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    a.build()
    # researcher gains a skill; developer is untouched.
    bus_client.post("/v1/register", json={
        "id": "researcher-primary", "callback": "http://localhost:9001", "pid": 1,
        "version": "0.8.0",
        "skills": [
            {"name": "find_papers", "description": ""},
            {"name": "synergize", "description": ""},
            {"name": "scoped_new", "description": ""},
        ],
    })
    diff = asyncio.run(a._resync_agent("researcher-primary"))
    assert diff["added"] == ["researcher-primary.scoped_new"]
    assert diff["removed"] == []
    names = {t.name for t in asyncio.run(a.mcp.list_tools())}
    assert "researcher-primary.scoped_new" in names
    assert "developer-primary.read_spec" in names  # other agent untouched


def test_resync_agent_error_on_fetch_failure_does_not_wipe(bus_client, monkeypatch):
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    a.build()
    before = {t.name for t in asyncio.run(a.mcp.list_tools())}

    async def _fail(path, params=None):
        return None

    monkeypatch.setattr(a, "_async_get", _fail)
    diff = asyncio.run(a._resync_agent("researcher-primary"))
    assert diff["error"] == "bus fetch failed"
    assert {t.name for t in asyncio.run(a.mcp.list_tools())} == before


def test_bus_force_resync_reemits_notification_with_no_changes(bus_client, monkeypatch):
    # FastMCP injects its own Context for the `ctx` param, and ctx.session is
    # unavailable outside a real request — so monkeypatch _notify_list_changed
    # to assert the tool re-emits UNCONDITIONALLY (even with no tool diff).
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    mcp = a.build()
    calls: list[int] = []

    async def _notify(ctx):
        calls.append(1)
        return True

    monkeypatch.setattr(a, "_notify_list_changed", _notify)
    result = asyncio.run(mcp.call_tool("bus_force_resync", {"agent_id": "researcher-primary"}))
    text = _extract_text(result)
    assert calls == [1]  # re-emitted even though nothing changed
    assert "resynced=True" in text
    assert "re-emitted" in text


def test_bus_force_resync_reports_added(bus_client):
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    mcp = a.build()
    bus_client.post("/v1/register", json={
        "id": "researcher-primary", "callback": "http://localhost:9001", "pid": 1,
        "version": "0.8.0",
        "skills": [
            {"name": "find_papers", "description": ""},
            {"name": "synergize", "description": ""},
            {"name": "freshly_added", "description": ""},
        ],
    })
    result = asyncio.run(mcp.call_tool("bus_force_resync", {"agent_id": "researcher-primary"}))
    text = _extract_text(result)
    assert "freshly_added" in text
    assert "+1" in text


def test_bus_force_resync_refreshes_changed_description(bus_client):
    # An agent that re-registers the SAME skill names with a revised
    # description must have its tool metadata refreshed — diffing live-vs-current
    # by name alone would report success while the client keeps the stale
    # description (codex review, fr_khonliang-bus_20f98355).
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    mcp = a.build()
    tool = "researcher-primary.find_papers"
    assert a._registered_tool_description(tool) == "Search for papers"

    # Re-register with the same names but a changed description for find_papers.
    bus_client.post("/v1/register", json={
        "id": "researcher-primary", "callback": "http://localhost:9001", "pid": 1,
        "version": "0.6.5",
        "skills": [
            {"name": "find_papers", "description": "Search for papers (v2)"},
            {"name": "synergize", "description": "Classify concepts"},
        ],
    })

    result = asyncio.run(mcp.call_tool("bus_force_resync", {"agent_id": "researcher-primary"}))
    text = _extract_text(result)
    assert "metadata" in text
    assert "find_papers" in text
    assert "+0" not in text and "-1" not in text  # not an add/remove
    assert a._registered_tool_description(tool) == "Search for papers (v2)"


def test_bus_force_resync_no_refresh_when_description_unchanged(bus_client):
    # Re-registering identical metadata must NOT churn the tool (no spurious
    # "metadata" refresh / remove+re-add).
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    mcp = a.build()
    bus_client.post("/v1/register", json={
        "id": "researcher-primary", "callback": "http://localhost:9001", "pid": 1,
        "version": "0.6.4",
        "skills": [
            {"name": "find_papers", "description": "Search for papers"},
            {"name": "synergize", "description": "Classify concepts"},
        ],
    })
    result = asyncio.run(mcp.call_tool("bus_force_resync", {"agent_id": "researcher-primary"}))
    text = _extract_text(result)
    assert "metadata" not in text


# -- tool-name length cap (Claude app connector trips the 64-char API limit) --
#
# The MCP client exposes each tool as ``mcp__khonliang-bus__<name>``; the Claude
# app forwards that raw to the API which rejects names >64 chars (the CLI
# sanitizes first, so only the app breaks). _fit_tool_name caps every exposed
# name at registration; dispatch is unaffected because the proxy routes on the
# captured agent_id/skill_name, not the exposed name.

from bus.mcp_adapter import MCP_TOOL_NAME_LIMIT, MCP_TOOL_NAME_PREFIX

_LONG_SKILL = "a_very_long_skill_name_that_blows_past_the_sixty_four_char_limit"


def test_fit_tool_name_caps_and_preserves():
    fit = BusMCPAdapter("http://testserver")._fit_tool_name
    budget = MCP_TOOL_NAME_LIMIT - len(MCP_TOOL_NAME_PREFIX)

    short = "researcher-primary.find_papers"
    assert fit(short) == short  # within budget → unchanged

    raw = f"developer-primary.{_LONG_SKILL}"
    fitted = fit(raw)
    assert len(MCP_TOOL_NAME_PREFIX + fitted) <= MCP_TOOL_NAME_LIMIT
    assert len(fitted) == budget                     # uses the full budget
    assert fitted.startswith("developer-primary.")   # agent_id front survives
    assert fit(raw) == fitted                         # deterministic

    # Distinct raw names with the same truncated prefix get distinct fitted
    # names (hash is of the FULL raw name).
    a = fit("developer-primary." + "x" * 60 + "_alpha")
    b = fit("developer-primary." + "x" * 60 + "_beta")
    assert a != b


def test_mcp_server_key_configurable_drives_budget(monkeypatch):
    # The client-facing server key (which the bus can't observe) is
    # configurable via constructor + env and drives the 64-char budget, so a
    # client registering under a longer/shorter key still gets correct caps.
    raw = "developer-primary." + "z" * 40  # over the default budget

    default = BusMCPAdapter("http://testserver")
    assert default._mcp_tool_prefix == "mcp__khonliang-bus__"

    # Constructor override — a longer key shrinks the budget; result still fits.
    longer = BusMCPAdapter("http://testserver", mcp_server_key="khonliang-bus-staging")
    assert longer._mcp_tool_prefix == "mcp__khonliang-bus-staging__"
    assert len(longer._mcp_tool_prefix + longer._fit_tool_name(raw)) <= MCP_TOOL_NAME_LIMIT
    # Tighter budget ⇒ at least as much truncation as the default.
    assert len(longer._fit_tool_name(raw)) < len(default._fit_tool_name(raw))

    # Env override path.
    monkeypatch.setenv("KHONLIANG_MCP_SERVER_KEY", "kb")
    env_keyed = BusMCPAdapter("http://testserver")
    assert env_keyed._mcp_tool_prefix == "mcp__kb__"
    # Shorter key ⇒ wider budget: a name the default would truncate now fits.
    name_45 = "developer-primary." + "w" * 27  # 45 chars: >44 (default) but <56 (kb)
    assert env_keyed._fit_tool_name(name_45) == name_45
    assert default._fit_tool_name(name_45) != name_45


def test_mcp_server_key_too_long_rejected():
    # A key so long it leaves no room to fit even a hashed name must fail fast,
    # not silently emit names that still exceed the 64-char limit.
    with pytest.raises(ValueError):
        BusMCPAdapter("http://testserver", mcp_server_key="k" * 60)


def test_long_server_key_overflowing_builtin_caught_at_build(bus_client):
    # A key short enough to pass the fitting-budget guard but long enough that a
    # fixed built-in bus_* name still exceeds 64 must be caught at build(), not
    # silently shipped to the client (built-ins aren't fitted).
    a = BusMCPAdapter("http://testserver", mcp_server_key="k" * 36)  # passes __init__
    _wire_http(a, bus_client)
    with pytest.raises(ValueError, match="exceed"):
        a.build()


def test_bus_matrix_unavailable_long_flow_shows_raw_name(bus_client):
    # An unavailable flow is never registered as a tool, so bus_matrix must show
    # its RAW name, not a fitted alias that no call_tool would resolve.
    long_flow = "evaluate_specification_against_the_entire_research_corpus_v9"
    bus_client.post("/v1/register", json={
        "id": "developer-primary", "callback": "http://localhost:9002", "pid": 2,
        "version": "0.1.0",
        "skills": [{"name": "read_spec", "description": "Parse a spec file"}],
        "collaborations": [{
            "name": long_flow,
            "description": "needs an impossible version",
            "requires": {"researcher": ">=99.0.0"},
            "steps": [{"call": "developer.read_spec"}],
        }],
    })
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    mcp = a.build()
    fitted = a._fit_tool_name(long_flow)
    matrix = _extract_text(asyncio.run(mcp.call_tool("bus_matrix", {})))
    assert long_flow in matrix      # unavailable flow advertised by its raw name
    assert fitted not in matrix     # not the non-existent fitted alias


def test_bus_skills_handle_gated_on_registration(bus_client):
    # The [tool: …] handle must appear only when the fitted tool is actually
    # registered — /v1/skills lists unhealthy agents too, whose skills have no
    # callable tool (codex review).
    _register_long_skill(bus_client)
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    mcp = a.build()
    fitted = a._fit_tool_name(f"researcher-primary.{_LONG_SKILL}")
    assert f"[tool: {fitted}]" in _extract_text(asyncio.run(mcp.call_tool("bus_skills", {})))
    # Simulate the skill not actually registered (unhealthy agent at build).
    a._registered_tools.discard(fitted)
    assert "[tool:" not in _extract_text(asyncio.run(mcp.call_tool("bus_skills", {})))


def test_bus_flows_raw_name_when_flow_not_registered(bus_client):
    # An available flow not registered this session (flow tools aren't refreshed
    # post-start) must show its raw name, not a fitted alias call_tool can't
    # resolve (codex review).
    long_flow = "evaluate_specification_against_the_entire_research_corpus_v7"
    bus_client.post("/v1/register", json={
        "id": "developer-primary", "callback": "http://localhost:9002", "pid": 2,
        "version": "0.1.0",
        "skills": [{"name": "read_spec", "description": "Parse a spec file"}],
        "collaborations": [{
            "name": long_flow, "description": "long", "requires": {},
            "steps": [{"call": "developer.read_spec"}],
        }],
    })
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    mcp = a.build()
    fitted = a._fit_tool_name(long_flow)
    assert fitted in _extract_text(asyncio.run(mcp.call_tool("bus_flows", {})))  # registered
    a._flow_tools.discard(fitted)
    a._registered_tools.discard(fitted)
    text = _extract_text(asyncio.run(mcp.call_tool("bus_flows", {})))
    assert long_flow in text and fitted not in text  # falls back to raw


def test_skill_flow_alias_collision_is_loud(bus_client, monkeypatch, caplog):
    # If a skill's fitted name collides with an already-registered flow tool,
    # drop it loudly (and return False so refresh_skills doesn't churn) rather
    # than treating it as a harmless duplicate (codex review).
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    a.build()
    a._flow_tools.add("aliased_flow")
    a._registered_tools.add("aliased_flow")
    monkeypatch.setattr(a, "_fit_tool_name", lambda raw: "aliased_flow")
    with caplog.at_level("ERROR"):
        registered = a._register_one_skill("researcher-primary", "find_papers")
    assert registered is False
    assert "aliased_flow" not in a._skill_routes        # flow alias not claimed by a skill
    assert any("collision" in r.message for r in caplog.records)


def _register_long_skill(bus_client, agent="researcher-primary"):
    bus_client.post("/v1/register", json={
        "id": agent, "callback": "http://localhost:9001", "pid": 1,
        "version": "0.6.4",
        "skills": [
            {"name": "find_papers", "description": "Search for papers"},
            {"name": _LONG_SKILL, "description": "Long-named skill"},
        ],
    })


def test_long_skill_registered_within_limit(bus_client):
    _register_long_skill(bus_client)
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    mcp = a.build()
    raw = f"researcher-primary.{_LONG_SKILL}"
    fitted = a._fit_tool_name(raw)

    names = {t.name for t in asyncio.run(mcp.list_tools())}
    assert fitted in names               # exposed under the fitted name
    assert raw not in names              # NOT under the over-limit raw name
    assert all(len(MCP_TOOL_NAME_PREFIX + n) <= MCP_TOOL_NAME_LIMIT
               for n in names if "." in n)  # every skill tool fits

    # bus_skills advertises the callable (fitted) tool name for capped skills.
    text = _extract_text(asyncio.run(mcp.call_tool("bus_skills", {})))
    assert f"[tool: {fitted}]" in text


def test_long_skill_dispatches_to_real_skill(bus_client):
    _register_long_skill(bus_client)
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)

    seen = {}

    async def mock_request(agent_id, operation, args, timeout=None):
        seen["agent_id"] = agent_id
        seen["operation"] = operation
        return {"result": "ok"}

    a._async_request = mock_request
    mcp = a.build()
    fitted = a._fit_tool_name(f"researcher-primary.{_LONG_SKILL}")
    asyncio.run(mcp.call_tool(fitted, {"args": "{}"}))
    # Routes on the REAL identity, not the truncated exposed name.
    assert seen == {"agent_id": "researcher-primary", "operation": _LONG_SKILL}


def test_refresh_skills_no_churn_for_long_named_skill(bus_client):
    # A long-named skill already registered must reconcile cleanly — the live
    # set is fitted the same way as the registered set, so no spurious
    # remove+re-add (which would have happened if live used raw names).
    _register_long_skill(bus_client)
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    a.build()
    diff = asyncio.run(a.refresh_skills())
    assert diff == {"added": [], "removed": []}


def test_resync_handles_long_agent_id_truncated_into_prefix(bus_client):
    # An agent_id long enough that _fit_tool_name truncates INSIDE the
    # 'agent_id.' prefix must still be resync-able. Ownership is tracked
    # explicitly (_skill_routes), not inferred from the truncated tool name —
    # a prefix match would find nothing and leave stale tools / phantom-add
    # (codex review).
    long_id = "really-long-agent-identifier-exceeding-forty-chars-primary"
    payload = lambda skills: {
        "id": long_id, "callback": "http://localhost:9009", "pid": 7,
        "version": "1.0.0", "skills": skills,
    }
    bus_client.post("/v1/register", json=payload([
        {"name": "alpha", "description": "A"},
        {"name": "beta", "description": "B"},
    ]))
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    mcp = a.build()

    fit = a._fit_tool_name
    name_alpha = fit(f"{long_id}.alpha")
    name_beta = fit(f"{long_id}.beta")
    # The fit truncated past the agent_id boundary, so a prefix match fails:
    assert not name_beta.startswith(f"{long_id}.")
    names = {t.name for t in asyncio.run(mcp.list_tools())}
    assert {name_alpha, name_beta} <= names

    # Drop 'beta'; force_resync must remove its now-stale tool.
    bus_client.post("/v1/register", json=payload([{"name": "alpha", "description": "A"}]))
    asyncio.run(mcp.call_tool("bus_force_resync", {"agent_id": long_id}))
    names_after = {t.name for t in asyncio.run(mcp.list_tools())}
    assert name_beta not in names_after   # stale tool removed
    assert name_alpha in names_after      # live tool retained


def test_fitted_name_collision_is_loud_not_silent(bus_client, monkeypatch, caplog):
    # A 48-bit hash makes collisions astronomically unlikely, but if two skills
    # ever fit to the same exposed name the second must be logged + dropped (its
    # route preserved for the first), never silently overwritten.
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    a.build()
    monkeypatch.setattr(a, "_fit_tool_name", lambda raw: "collide.name")
    a._register_one_skill("researcher-primary", "find_papers")
    with caplog.at_level("ERROR"):
        a._register_one_skill("developer-primary", "read_spec")
    assert a._skill_routes["collide.name"] == ("researcher-primary", "find_papers")
    assert any("collision" in r.message for r in caplog.records)


def test_long_flow_name_fitted_and_discoverable(bus_client):
    # A long flow name is capped to fit the API limit; bus_flows must advertise
    # the EXPOSED (callable) name, not the raw one, or the catalog points at a
    # tool that doesn't exist (codex review).
    long_flow = "evaluate_specification_against_the_entire_research_corpus_v2"
    bus_client.post("/v1/register", json={
        "id": "developer-primary", "callback": "http://localhost:9002", "pid": 2,
        "version": "0.1.0",
        "skills": [{"name": "read_spec", "description": "Parse a spec file"}],
        "collaborations": [{
            "name": long_flow,
            "description": "long flow",
            "requires": {},
            "steps": [{"call": "developer.read_spec"}],
        }],
    })
    a = BusMCPAdapter("http://testserver")
    _wire_http(a, bus_client)
    mcp = a.build()

    fitted = a._fit_tool_name(long_flow)
    assert fitted != long_flow                                       # was capped
    assert len(MCP_TOOL_NAME_PREFIX + fitted) <= MCP_TOOL_NAME_LIMIT
    names = {t.name for t in asyncio.run(mcp.list_tools())}
    assert fitted in names and long_flow not in names               # registered fitted

    text = _extract_text(asyncio.run(mcp.call_tool("bus_flows", {})))
    assert fitted in text and long_flow not in text                 # advertised fitted

    matrix = _extract_text(asyncio.run(mcp.call_tool("bus_matrix", {})))
    assert fitted in matrix and long_flow not in matrix             # matrix consistent too


# -- configurable timeout (FR fr_khonliang_a3dc662d) --
#
# Root cause: the adapter hardcoded httpx timeouts at 30s, silently
# truncating any skill whose local inference exceeded that window even
# though the server-side agent often completed the work. Tests below
# cover the four acceptance behaviors: (1) the library fallback default
# moved above 30s; (2) the fallback is overridable at construction and
# via env/CLI; (3) a per-call ``_mcp_timeout`` arg wins over the default
# and is stripped before forwarding to the skill handler; (4) timeout
# errors surface as non-empty strings carrying ``timed_out=true``.


def test_default_timeout_is_above_30s(adapter):
    """The library fallback must exceed the historic 30s hardcoded cap.

    The exact value may shift with empirical evidence; what matters is
    that 14-16B local reviewers (30-35s typical) aren't truncated.
    """
    assert adapter.default_timeout_s > 30.0


def test_default_timeout_constructor_override():
    a = BusMCPAdapter("http://testserver", default_timeout_s=120.0)
    assert a.default_timeout_s == 120.0


def test_resolve_default_timeout_reads_env(monkeypatch):
    from bus.mcp_adapter import DEFAULT_MCP_TIMEOUT_S, _resolve_default_timeout

    monkeypatch.setenv("KHONLIANG_MCP_DEFAULT_TIMEOUT", "180")
    assert _resolve_default_timeout(None) == 180.0

    monkeypatch.delenv("KHONLIANG_MCP_DEFAULT_TIMEOUT", raising=False)
    assert _resolve_default_timeout(None) == DEFAULT_MCP_TIMEOUT_S

    monkeypatch.setenv("KHONLIANG_MCP_DEFAULT_TIMEOUT", "not-a-number")
    assert _resolve_default_timeout(None) == DEFAULT_MCP_TIMEOUT_S

    monkeypatch.setenv("KHONLIANG_MCP_DEFAULT_TIMEOUT", "-5")
    assert _resolve_default_timeout(None) == DEFAULT_MCP_TIMEOUT_S

    # Explicit CLI wins over env.
    monkeypatch.setenv("KHONLIANG_MCP_DEFAULT_TIMEOUT", "45")
    assert _resolve_default_timeout(90.0) == 90.0


def test_slow_skill_under_cap_returns_payload(adapter):
    """Regression: a 45s-simulated skill must return its payload under a
    120s cap. Uses mocking so we never actually sleep 45s.

    Covers FR acceptance: configuring a default cap > 30s lets long calls
    complete without truncation.
    """
    adapter.default_timeout_s = 120.0
    captured: dict = {}

    async def mock_request(agent_id, operation, args, timeout=None):
        captured["timeout"] = timeout
        # Returns a completed result; by contract the adapter treats this
        # as a non-timeout regardless of wall time.
        return {"result": "findings payload from a long-running reviewer"}

    adapter._async_request = mock_request
    mcp = adapter.build()
    result = asyncio.run(mcp.call_tool(
        "researcher-primary.find_papers",
        {"args": json.dumps({"query": "long"})},
    ))
    payload = json.loads(_extract_text(result))
    assert payload["ok"] is True
    assert payload["content"] == "findings payload from a long-running reviewer"
    # The adapter-level default should thread through (None here means
    # "use adapter default" — the skill-proxy doesn't force-pass it).
    assert captured["timeout"] is None


def test_per_call_mcp_timeout_hint_overrides_default(adapter):
    """``_mcp_timeout`` in skill args wins over the adapter default and is
    stripped before reaching the skill handler."""
    captured: dict = {}

    async def mock_request(agent_id, operation, args, timeout=None):
        captured["timeout"] = timeout
        captured["args"] = dict(args)
        return {"result": "ok"}

    adapter._async_request = mock_request
    mcp = adapter.build()
    asyncio.run(mcp.call_tool(
        "researcher-primary.find_papers",
        {"args": json.dumps({"query": "q", "_mcp_timeout": 200})},
    ))
    assert captured["timeout"] == 200.0
    assert "_mcp_timeout" not in captured["args"]
    assert captured["args"] == {"query": "q"}


def test_skill_proxy_exposes_mcp_timeout_in_schema(adapter):
    """``fr_bus_4a1f21c8``: the auto-generated skill-proxy tool's input
    schema must surface ``mcp_timeout`` as a top-level optional integer
    so callers can discover the override without prior knowledge of the
    in-args hint convention. (FastMCP rejects underscore-prefixed
    parameter names, so the schema-level kwarg drops the leading
    underscore that the in-args hint still carries.)"""
    mcp = adapter.build()
    tools = asyncio.run(mcp.list_tools())
    skill_tools = [t for t in tools if t.name == "researcher-primary.find_papers"]
    assert skill_tools, "expected the skill-proxy tool to be registered"
    schema = skill_tools[0].inputSchema
    props = schema.get("properties", {})
    assert "mcp_timeout" in props, (
        f"mcp_timeout missing from skill-proxy schema: {sorted(props)}"
    )
    # Required must remain empty for the skill-proxy — both args and
    # mcp_timeout are optional.
    assert "mcp_timeout" not in schema.get("required", [])


def test_per_call_mcp_timeout_kwarg_overrides_default(adapter):
    """Top-level ``mcp_timeout`` kwarg on the skill-proxy tool wins
    over the adapter default and is not forwarded into the skill args."""
    captured: dict = {}

    async def mock_request(agent_id, operation, args, timeout=None):
        captured["timeout"] = timeout
        captured["args"] = dict(args)
        return {"result": "ok"}

    adapter._async_request = mock_request
    mcp = adapter.build()
    asyncio.run(mcp.call_tool(
        "researcher-primary.find_papers",
        {"args": json.dumps({"query": "q"}), "mcp_timeout": 250},
    ))
    assert captured["timeout"] == 250.0
    assert "_mcp_timeout" not in captured["args"]
    assert captured["args"] == {"query": "q"}


def test_per_call_mcp_timeout_kwarg_wins_over_in_args_hint(adapter):
    """When both the top-level kwarg and the in-args hint are supplied,
    the kwarg wins (it's the discoverable surface). Either path strips
    the in-args copy from the forwarded args."""
    captured: dict = {}

    async def mock_request(agent_id, operation, args, timeout=None):
        captured["timeout"] = timeout
        captured["args"] = dict(args)
        return {"result": "ok"}

    adapter._async_request = mock_request
    mcp = adapter.build()
    asyncio.run(mcp.call_tool(
        "researcher-primary.find_papers",
        {
            "args": json.dumps({"query": "q", "_mcp_timeout": 100}),
            "mcp_timeout": 300,
        },
    ))
    assert captured["timeout"] == 300.0
    assert "_mcp_timeout" not in captured["args"]
    assert captured["args"] == {"query": "q"}


def test_invalid_mcp_timeout_kwarg_falls_back_to_in_args_hint(adapter):
    """An invalid top-level kwarg must fall through to the in-args hint
    rather than poisoning the call. Mirrors the existing in-args
    silent-fallback contract."""
    captured: dict = {}

    async def mock_request(agent_id, operation, args, timeout=None):
        captured["timeout"] = timeout
        return {"result": "ok"}

    adapter._async_request = mock_request
    mcp = adapter.build()
    # FastMCP validates the kwarg as int at the schema layer, so non-numeric
    # values never reach our handler. We exercise the silent-fallback path
    # with numeric-but-non-positive values that survive parameter validation.
    for bad in (-5, 0):
        asyncio.run(mcp.call_tool(
            "researcher-primary.find_papers",
            {
                "args": json.dumps({"query": "q", "_mcp_timeout": 120}),
                "mcp_timeout": bad,
            },
        ))
        assert captured["timeout"] == 120.0


def test_invalid_mcp_timeout_hint_falls_back_silently(adapter):
    """Non-numeric / non-positive hints must not crash; adapter default
    applies instead."""
    captured: dict = {}

    async def mock_request(agent_id, operation, args, timeout=None):
        captured["timeout"] = timeout
        return {"result": "ok"}

    adapter._async_request = mock_request
    mcp = adapter.build()
    for bad in ("not-a-number", -5, 0):
        asyncio.run(mcp.call_tool(
            "researcher-primary.find_papers",
            {"args": json.dumps({"query": "q", "_mcp_timeout": bad})},
        ))
        assert captured["timeout"] is None


def test_coerce_timeout_rejects_non_finite_values():
    """``_coerce_timeout`` must reject ``nan`` / ``inf`` / ``-inf`` so that
    a JSON payload carrying ``NaN`` or ``Infinity`` (which ``json.loads``
    happily parses) cannot disable the timeout cap or crash ``httpx``
    downstream. Mirrors the CLI ``_resolve_default_timeout`` invariant."""
    a = BusMCPAdapter("http://testserver")
    for bad in (float("nan"), float("inf"), float("-inf")):
        assert a._coerce_timeout(bad) is None
        assert a._coerce_timeout(bad, "mcp_timeout") is None


def test_in_args_timeout_hint_silently_drops_non_finite(adapter):
    """End-to-end: an ``_mcp_timeout`` hint of ``Infinity`` (parseable by
    json.loads) must fall back to the adapter default rather than reach
    ``httpx.Timeout(inf)`` which would silently disable the cap."""
    captured: dict = {}

    async def mock_request(agent_id, operation, args, timeout=None):
        captured["timeout"] = timeout
        return {"result": "ok"}

    adapter._async_request = mock_request
    mcp = adapter.build()
    # ``Infinity`` is non-standard JSON but Python's ``json.loads`` accepts
    # it by default. Build the args string by hand so the malicious value
    # survives all the way to ``_coerce_timeout``.
    asyncio.run(mcp.call_tool(
        "researcher-primary.find_papers",
        {"args": '{"query": "q", "_mcp_timeout": Infinity}'},
    ))
    assert captured["timeout"] is None


def test_skill_timeout_returns_non_empty_error_with_marker(adapter):
    """Regression: when a call exceeds the cap, the MCP response must be a
    non-empty string including ``timed_out=true`` — not the historical
    silent ``{"error": ""}``. Also preserves trace_id when bus supplied one.
    """
    async def mock_request(agent_id, operation, args, timeout=None):
        # Emulate the shape _async_request returns on httpx.TimeoutException
        return {
            "error": f"mcp transport timeout after {(timeout or 60.0) + 5.0:.1f}s",
            "timed_out": True,
            "timeout_s": timeout or 60.0,
        }

    adapter._async_request = mock_request
    mcp = adapter.build()
    result = asyncio.run(mcp.call_tool(
        "researcher-primary.find_papers",
        {"args": json.dumps({"query": "q", "_mcp_timeout": 30})},
    ))
    text = _extract_text(result)
    # Non-empty, informative.
    assert text.strip()
    assert "error:" in text
    assert "timed_out=true" in text
    assert "timeout_s=30" in text


def test_format_error_preserves_trace_id():
    """Trace ids from the bus survive into the rendered error string so
    operators can cross-reference a usage row recorded server-side even
    when the MCP channel truncated."""
    a = BusMCPAdapter("http://testserver")
    out = a._format_error({
        "error": "mcp transport timeout after 65.0s",
        "timed_out": True,
        "timeout_s": 60.0,
        "trace_id": "trace-abc123",
    })
    assert "timed_out=true" in out
    assert "trace_id=trace-abc123" in out
    assert "error: mcp transport timeout" in out


def test_format_error_plain_bus_error_stays_simple():
    """Non-timeout bus errors don't get the timeout marker appended."""
    a = BusMCPAdapter("http://testserver")
    out = a._format_error({"error": "agent unreachable"})
    assert out == "error: agent unreachable"


def test_async_request_passes_resolved_timeout_to_bus(monkeypatch):
    """The ``timeout`` field in the /v1/request body must be the resolved
    value, not the old hardcoded 30. This is what caps the bus→agent call
    server-side; if it's too low, the bus truncates before the adapter.
    """
    a = BusMCPAdapter("http://testserver", default_timeout_s=120.0)
    captured: dict = {}

    class _Response:
        def json(self):
            return {"result": "ok"}

    async def fake_post(url, json=None, timeout=None):
        captured["json"] = json
        captured["transport_timeout"] = timeout
        return _Response()

    monkeypatch.setattr(a._async_http, "post", fake_post)
    result = asyncio.run(a._async_request("agent", "op", {"x": 1}, timeout=200.0))
    assert result == {"result": "ok"}
    assert captured["json"]["timeout"] == 200.0
    # Transport timeout gets a small buffer above the bus-side timeout.
    assert captured["transport_timeout"].read > 200.0


def test_async_request_surfaces_timeout_with_marker(monkeypatch):
    """httpx.TimeoutException must map to a structured error dict carrying
    ``timed_out=true`` — this is the plumbing that makes
    ``test_skill_timeout_returns_non_empty_error_with_marker`` possible
    end-to-end in production."""
    a = BusMCPAdapter("http://testserver", default_timeout_s=60.0)

    async def fake_post(*args, **kwargs):
        raise httpx.ReadTimeout("simulated")

    monkeypatch.setattr(a._async_http, "post", fake_post)
    result = asyncio.run(a._async_request("agent", "op", {}, timeout=45.0))
    assert result["timed_out"] is True
    assert result["timeout_s"] == 45.0
    assert "timeout" in result["error"].lower()


def test_async_post_surfaces_timeout_with_marker(monkeypatch):
    a = BusMCPAdapter("http://testserver", default_timeout_s=60.0)

    async def fake_post(*args, **kwargs):
        raise httpx.ReadTimeout("simulated")

    monkeypatch.setattr(a._async_http, "post", fake_post)
    result = asyncio.run(a._async_post("/v1/flow", {}, http_timeout=30.0))
    assert result["timed_out"] is True
    assert result["timeout_s"] == 30.0


def test_resolve_default_timeout_rejects_invalid_cli_value():
    """CLI ``--default-timeout`` is an explicit operator choice: non-positive
    or non-finite values must raise rather than silently fall back. This
    prevents a bad flag from propagating into ``httpx.Timeout(...)`` where
    the failure would be noisier and further from its cause.
    """
    from bus.mcp_adapter import _resolve_default_timeout

    for bad in (0, -1, -0.5, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError, match="positive finite"):
            _resolve_default_timeout(bad)


def test_resolve_default_timeout_accepts_positive_cli_value():
    from bus.mcp_adapter import _resolve_default_timeout

    assert _resolve_default_timeout(0.1) == 0.1
    assert _resolve_default_timeout(300.0) == 300.0


def test_flow_proxy_forwards_mcp_timeout_into_flow_request():
    """The ``_mcp_timeout`` hint on a flow invocation must be forwarded to
    ``FlowRequest.timeout`` so ``FlowEngine._call_agent`` extends its
    per-step cap. Without this plumbing the engine's built-in 30s cap would
    truncate slow inner-agent calls even when the outer MCP timeout is
    generous.
    """
    a = BusMCPAdapter("http://testserver")
    captured: dict = {}

    async def mock_post(path, body, http_timeout=None):
        captured["path"] = path
        captured["body"] = body
        captured["http_timeout"] = http_timeout
        return {"result": "ok"}

    # Register a fake flow so the _flow_proxy tool exists.
    a._get = lambda path, params=None: (
        {"available": [{"name": "evaluate_spec", "description": "fake"}]}
        if path == "/v1/flows"
        else None
    )
    a._async_post = mock_post
    mcp = a.build()
    asyncio.run(mcp.call_tool(
        "evaluate_spec",
        {"args": json.dumps({"path": "/x.md", "_mcp_timeout": 180})},
    ))
    assert captured["path"] == "/v1/flow"
    assert captured["body"]["flow_id"] == "evaluate_spec"
    assert captured["body"]["timeout"] == 180.0
    assert captured["body"]["args"] == {"path": "/x.md"}
    # And the transport cap still gets the +5s buffer above the hint.
    assert captured["http_timeout"] == 185.0


def test_flow_proxy_omits_timeout_when_not_supplied():
    """When no ``_mcp_timeout`` hint is passed, the flow body must not carry
    a ``timeout`` field — the engine falls back to its own default."""
    a = BusMCPAdapter("http://testserver")
    captured: dict = {}

    async def mock_post(path, body, http_timeout=None):
        captured["body"] = body
        return {"result": "ok"}

    a._get = lambda path, params=None: (
        {"available": [{"name": "evaluate_spec", "description": "fake"}]}
        if path == "/v1/flows"
        else None
    )
    a._async_post = mock_post
    mcp = a.build()
    asyncio.run(mcp.call_tool(
        "evaluate_spec",
        {"args": json.dumps({"path": "/x.md"})},
    ))
    assert "timeout" not in captured["body"]


def test_flow_proxy_exposes_mcp_timeout_in_schema():
    """``fr_bus_4a1f21c8``: parity with skill-proxy — the flow-proxy
    schema must also surface ``mcp_timeout`` so the discoverable
    surface is uniform across both auto-generated tool families."""
    a = BusMCPAdapter("http://testserver")
    a._get = lambda path, params=None: (
        {"available": [{"name": "evaluate_spec", "description": "fake"}]}
        if path == "/v1/flows"
        else None
    )
    mcp = a.build()
    tools = asyncio.run(mcp.list_tools())
    flow_tools = [t for t in tools if t.name == "evaluate_spec"]
    assert flow_tools, "expected the flow-proxy tool to be registered"
    props = flow_tools[0].inputSchema.get("properties", {})
    assert "mcp_timeout" in props, (
        f"mcp_timeout missing from flow-proxy schema: {sorted(props)}"
    )


def test_flow_proxy_kwarg_threads_into_flow_request_timeout():
    """Top-level ``mcp_timeout`` kwarg on a flow-proxy invocation must
    feed both the FlowRequest.timeout field and the +5s transport cap,
    matching the existing in-args hint plumbing."""
    a = BusMCPAdapter("http://testserver")
    captured: dict = {}

    async def mock_post(path, body, http_timeout=None):
        captured["body"] = body
        captured["http_timeout"] = http_timeout
        return {"result": "ok"}

    a._get = lambda path, params=None: (
        {"available": [{"name": "evaluate_spec", "description": "fake"}]}
        if path == "/v1/flows"
        else None
    )
    a._async_post = mock_post
    mcp = a.build()
    asyncio.run(mcp.call_tool(
        "evaluate_spec",
        {"args": json.dumps({"path": "/x.md"}), "mcp_timeout": 240},
    ))
    assert captured["body"]["timeout"] == 240.0
    assert captured["body"]["args"] == {"path": "/x.md"}
    assert captured["http_timeout"] == 245.0


async def test_aclose_closes_both_clients_and_is_idempotent():
    """fr_khonliang-bus_f6da19a7: aclose() releases both httpx clients and is
    safe to call more than once."""
    a = BusMCPAdapter("http://testserver")
    assert not a._http.is_closed
    assert not a._async_http.is_closed

    await a.aclose()

    assert a._http.is_closed
    assert a._async_http.is_closed

    # Idempotent — a second call is a no-op and must not raise.
    await a.aclose()
