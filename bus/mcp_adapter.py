"""Bus-MCP adapter — makes the bus the single MCP Claude connects to.

A thin FastMCP bridge that:
  1. On startup: fetches registered agents + skills from the bus
  2. Generates @mcp.tool() for each skill (namespaced: agent_id.skill_name)
  3. Generates @mcp.tool() for each validated collaborative flow
  4. Routes tool calls through the bus via POST /v1/request
  5. Subscribes to bus.registry_changed for dynamic tool refresh

Invocation (``--bus`` optional — auto-discovers ``~/.khonliang/bus.sock``, see
``docs/bus-transport-contract.md``)::

    python -m bus.mcp_adapter                 # discover: env → UDS → TCP default
    python -m bus.mcp_adapter --bus unix:///home/me/.khonliang/bus.sock
    python -m bus.mcp_adapter --bus http://localhost:8787

Or in .mcp.json (no bus URL needed)::

    {
      "mcpServers": {
        "khonliang": {
          "command": "python",
          "args": ["-m", "bus.mcp_adapter"]
        }
      }
    }
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import ipaddress
import json
import logging
import math
import os
import socket
import sys
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx
from mcp.server.fastmcp import Context, FastMCP

from bus.origin_tokens import DEFAULT_ORIGIN_TOKEN_DIR, read_token
from bus.response_envelope import (
    build_response_envelope,
    dumps_envelope,
    extract_response_budget,
    serialize_result,
)

logger = logging.getLogger(__name__)

# Library fallback. Raised from 30 -> 60 after empirical evidence that 14-16B
# local Ollama reviewers legitimately run 30-35s and 30s truncated mid-flight
# (FR fr_khonliang_a3dc662d). 60s is a tighter ceiling than the 120s default
# most skills want; adapter config + per-call hint take precedence.
DEFAULT_MCP_TIMEOUT_S: float = 60.0

# Skill-arg control-plane hint. Stripped from args before forwarding so the
# skill handler never sees it.
MCP_TIMEOUT_ARG: str = "_mcp_timeout"

# The MCP client publishes each tool as ``mcp__<server-key>__<name>`` where
# ``<server-key>`` is the CLIENT's config key for this server (the ``.mcp.json``
# / codex ``[mcp_servers.<key>]`` entry). The Claude app's connector path
# forwards that raw string straight to the API, which REJECTS tool names over 64
# chars — and the app's chat breaks outright when it does. The bus CLI
# sanitizes/truncates first so it never trips; the app does. We can't patch the
# app's validator, so the cap has to hold here, at registration.
# ``_fit_tool_name`` enforces it for every skill and flow tool.
#
# The bus process can't OBSERVE the client's config key, so it's configurable
# (constructor arg / ``KHONLIANG_MCP_SERVER_KEY`` env). The default matches the
# README example and the deployed config; set it to match if a client registers
# the server under a different (especially longer) key, or the budget will be
# wrong and overlong names will still slip through.
MCP_TOOL_NAME_LIMIT: int = 64
DEFAULT_MCP_SERVER_KEY: str = "khonliang-bus"

# Length of the disambiguating suffix a fitted name carries: ``_`` + 12 hex
# chars (48-bit blake2s digest). A name that must be truncated needs at least
# this much budget plus a few readable chars; a server key long enough to leave
# less than _MIN_TOOL_NAME_BUDGET is a misconfiguration we reject at startup
# (otherwise we couldn't guarantee a <=64-char name at all).
_FIT_HASH_BYTES: int = 6
_FIT_SUFFIX_LEN: int = 1 + _FIT_HASH_BYTES * 2  # "_" + hex
_MIN_TOOL_NAME_BUDGET: int = _FIT_SUFFIX_LEN + 3


def _mcp_tool_prefix(server_key: str) -> str:
    """The client-applied tool-name prefix for a given server config key."""
    return f"mcp__{server_key}__"


def _resolve_mcp_server_key(explicit: str | None) -> str:
    """Resolve the client-facing server key: explicit arg > env > default."""
    for candidate in (explicit, os.environ.get("KHONLIANG_MCP_SERVER_KEY")):
        if candidate and candidate.strip():
            return candidate.strip()
    return DEFAULT_MCP_SERVER_KEY


# Default prefix (default server key) — the budget any client using the
# documented key gets. Per-instance prefix lives on the adapter.
MCP_TOOL_NAME_PREFIX: str = _mcp_tool_prefix(DEFAULT_MCP_SERVER_KEY)

# Discovery moved to the dependency-free bus.discovery (fr_khonliang-bus_70862caa
# PR 2) so non-MCP clients (the log agent) can import it without dragging in the
# optional ``mcp`` package. Re-exported here for existing callers.
from bus.auth import TOKEN_ENV, TOKEN_FILE_ENV, read_client_token
from bus.discovery import BUS_SOCK_PATH, _socket_live, discover_bus  # noqa: F401


class BusMCPAdapter:
    """Translates between MCP (stdio, Claude-facing) and the bus (HTTP).

    Per-call timeout precedence (high → low). When set, ``mcp_timeout``
    or the legacy in-args hint applies symmetrically: it caps the
    adapter→bus transport AND is forwarded as ``FlowRequest.timeout``
    on flow calls / the bus's per-request ``timeout`` field on skill
    calls, so the bus-side cap matches the adapter-side cap.

    1. Top-level ``mcp_timeout`` kwarg on the auto-generated MCP tool
       (visible in the tool's JSON schema, so Claude can discover it
       without prior knowledge of the in-args hint). FastMCP rejects
       parameter names starting with ``_``, so the schema-level kwarg
       drops the underscore that the in-args hint and the library
       constant still carry.
    2. Per-call ``_mcp_timeout`` hint inside the skill-or-flow JSON
       ``args`` string (legacy / undiscoverable but still honored).
       Stripped before forwarding to the skill handler.

    When NO per-call override is supplied, the adapter default
    (``default_timeout_s``) and library fallback only cap the
    adapter→bus transport, NOT the server-side execution:

    3. Adapter default set at construction (``default_timeout_s``),
       normally resolved from ``KHONLIANG_MCP_DEFAULT_TIMEOUT`` env
       var in ``main()``. Skill calls pass it as the bus's per-request
       ``timeout`` field too. **Flow calls do not** — without an
       override, ``FlowRequest.timeout`` is omitted and the engine
       falls back to its own built-in per-step cap, so the adapter
       default acts purely as the transport-side ceiling on flows.
    4. Library fallback (``DEFAULT_MCP_TIMEOUT_S`` = 60s) — same
       caveat as (3) for flows.

    A per-skill default from the ``Skill`` descriptor is a deliberate
    future extension (would require a bus-lib + registry schema
    change) tracked separately; today the per-call hint covers slow
    skills.
    """

    def __init__(
        self,
        bus_url: str,
        default_timeout_s: float | None = None,
        mcp_server_key: str | None = None,
        bus_token: str | None = None,
        origin_token_file: str | Path | None = None,
        allow_insecure_tailnet: bool = False,
    ):
        # A ``unix://<path>`` target routes over a Unix domain socket
        # (docs/bus-transport-contract.md, fr_khonliang-bus_aa5b25cf): httpx needs
        # a dummy scheme+host to build request URLs, and the uds= transport dials
        # the socket. A normal ``http(s)://…`` target is used as-is.
        self._uds_path: str | None = None
        if bus_url.startswith("unix://"):
            self._uds_path = bus_url[len("unix://"):]
            self.bus_url = "http://localhost"
        else:
            self.bus_url = bus_url.rstrip("/")
        self.default_timeout_s = (
            float(default_timeout_s)
            if default_timeout_s is not None
            else DEFAULT_MCP_TIMEOUT_S
        )
        # Client-facing server key drives the 64-char tool-name budget (see
        # module notes). Resolved once here so _fit_tool_name is cheap.
        self._mcp_server_key = _resolve_mcp_server_key(mcp_server_key)
        self._mcp_tool_prefix = _mcp_tool_prefix(self._mcp_server_key)
        budget = MCP_TOOL_NAME_LIMIT - len(self._mcp_tool_prefix)
        if budget < _MIN_TOOL_NAME_BUDGET:
            # A key this long leaves too few chars to fit even a hashed name
            # under the API limit — fail fast rather than emit names that still
            # exceed 64 and break the client.
            raise ValueError(
                f"MCP server key {self._mcp_server_key!r} is too long: leaves "
                f"{budget} chars for tool names (need >= {_MIN_TOOL_NAME_BUDGET}). "
                "Register the server under a shorter .mcp.json key."
            )
        # Construct httpx clients with the adapter default timeout as the
        # client-level cap. Call sites that need a longer window (or shorter)
        # pass a per-request ``timeout=`` kwarg which overrides the client
        # default, so slow skills can run to completion while short calls
        # still return quickly.
        _timeout = httpx.Timeout(self.default_timeout_s)
        explicit_origin = origin_token_file or os.environ.get("KHONLIANG_BUS_ORIGIN_TOKEN_FILE")
        headers = {}
        if not _is_local_bus(bus_url):
            if explicit_origin or bus_token:
                parsed = urlparse(bus_url)
                try:
                    is_cgnat = ipaddress.ip_address(parsed.hostname or "") in _TAILSCALE_IPV4
                except ValueError:
                    is_cgnat = False
                secure = parsed.scheme == "https" or (
                    parsed.scheme == "http" and (is_cgnat or allow_insecure_tailnet)
                )
                if not secure or not parsed.hostname or parsed.username is not None:
                    raise ValueError("remote bus credentials require HTTPS or explicitly trusted tailnet HTTP without userinfo")
            if explicit_origin:
                headers = {"Authorization": f"Bearer {read_token(Path(explicit_origin).expanduser())}"}
        else:
            token_path = Path(explicit_origin or DEFAULT_ORIGIN_TOKEN_DIR / "clients" / "mcp.token").expanduser()
            try:
                headers = {"Authorization": f"Bearer {read_token(token_path)}"}
            except (OSError, ValueError):
                if origin_token_file:
                    raise
        # Connect to the bus directly, never through an ambient proxy that
        # would also receive its credentials.
        if self._uds_path is not None:
            self._http = httpx.Client(
                transport=httpx.HTTPTransport(uds=self._uds_path), timeout=_timeout, headers=headers, trust_env=False,
            )
            self._async_http = httpx.AsyncClient(
                transport=httpx.AsyncHTTPTransport(uds=self._uds_path), timeout=_timeout, headers=headers, trust_env=False,
            )
        else:
            self._http = httpx.Client(timeout=_timeout, headers=headers, trust_env=False)
            self._async_http = httpx.AsyncClient(timeout=_timeout, headers=headers, trust_env=False)
        # Override the default origin bearer only on lifecycle calls. An empty
        # value suppresses fallback to the origin bearer if no control token
        # was configured.
        self._lifecycle_headers = {"Authorization": f"Bearer {bus_token}" if bus_token else ""}
        self._closed = False
        self.mcp = FastMCP("khonliang-bus")
        self._registered_tools: set[str] = set()
        # Subset of _registered_tools that are collaborative-flow tools (not
        # agent skills). Tracked explicitly so refresh_skills reconciles skill
        # tools by TYPE (registered minus flows) rather than by name pattern —
        # a flow named with a dot (e.g. ``evaluate_spec.v2``) must not be
        # misread as an ``agent_id.skill`` tool (fr_khonliang-bus_f01ee092).
        self._flow_tools: set[str] = set()
        # Exposed (possibly fitted) skill-tool name -> (agent_id, skill_name).
        # Ownership is tracked explicitly rather than parsed back out of the
        # tool name, because _fit_tool_name may truncate the name (even inside
        # the ``agent_id.`` prefix for a very long agent id), so a prefix match
        # can't reliably identify an agent's tools during a scoped resync.
        self._skill_routes: dict[str, tuple[str, str]] = {}

    def build(self) -> FastMCP:
        """Fetch bus state and generate MCP tools. Call once before run."""
        self._register_bus_tools()
        self._register_skill_tools()
        self._register_flow_tools()
        self._assert_tool_names_within_limit()
        return self.mcp

    async def aclose(self) -> None:
        """Close the adapter's sync + async httpx clients.

        ``__init__`` opens an ``httpx.Client`` and ``httpx.AsyncClient`` but the
        adapter had no lifecycle hook to release them, so a graceful shutdown or
        an embedding host would leak the connection pools / emit unclosed-client
        ResourceWarnings (fr_khonliang-bus_f6da19a7). Idempotent — safe to call
        more than once; a second call is a no-op.
        """
        if self._closed:
            return
        self._closed = True
        self._http.close()
        await self._async_http.aclose()

    def _assert_tool_names_within_limit(self) -> None:
        """Fail fast if any REGISTERED tool name would exceed the API limit.

        Skill/flow names are capped by _fit_tool_name, but built-in ``bus_*``
        tools register under fixed names — for a long custom server key the
        prefix can push those over 64 even when the fitting budget is fine. This
        is the single backstop guaranteeing the client never receives an
        over-limit name (no matter the surface that produced it).
        """
        try:
            names = list(self.mcp._tool_manager._tools.keys())
        except Exception:
            names = list(self._registered_tools)
        over = sorted(
            n for n in names
            if len(self._mcp_tool_prefix) + len(n) > MCP_TOOL_NAME_LIMIT
        )
        if over:
            raise ValueError(
                f"{len(over)} tool name(s) exceed the {MCP_TOOL_NAME_LIMIT}-char "
                f"API limit under server key {self._mcp_server_key!r} (prefix "
                f"{self._mcp_tool_prefix!r}): {over[:5]}. Skill/flow names are "
                "capped automatically, so an over-limit name here is a built-in "
                "bus_* tool — the server key is too long; use a shorter "
                ".mcp.json key."
            )

    def _register_bus_tools(self) -> None:
        """Register built-in bus management tools."""
        mcp = self.mcp
        adapter = self

        def _format_lifecycle(op: str, agent_id: str, result: dict) -> str:
            """Terse, structured response for lifecycle ops.

            Distinguishes transport failures (no ``id`` in the envelope,
            because ``_async_post`` caught an exception before reaching the
            bus) from bus-reported outcomes (always include ``id``):

            - transport error              → "error[{op}]: <msg>"
            - bus-reported 'not installed' → "{id}: {op} not installed"
            - bus-reported spawn error     → "{id}: {op} error: <msg>"
            - already running              → "{id}: {op} already_running"
            - normal success               → "{id}: {op} {status}[ pid={pid}]"

            ``op`` is included in every line so failures and successes carry
            the operation context (useful when a caller batches or logs).
            """
            # Transport error: _async_post returned {"error": ...} without id
            if "id" not in result and "error" in result:
                return f"error[{op}]: {result['error']}"
            # HTTP error from the bus (e.g. 401 without the bus token)
            if "id" not in result and "detail" in result:
                return f"error[{op}]: {result['detail']}"

            err = result.get("error")
            if err == "not installed":
                return f"{agent_id}: {op} not installed"
            if err:
                # Bus-scoped failure (e.g., subprocess spawn exception)
                return f"{agent_id}: {op} error: {err}"

            status = result.get("status", "unknown")
            pid = result.get("pid")
            if pid is not None:
                return f"{agent_id}: {op} {status} pid={pid}"
            return f"{agent_id}: {op} {status}"

        @mcp.tool()
        async def bus_services(probe: bool = False) -> str:
            """List all registered agents with their skills and status.

            Status is derived live, not just echoed from the catalog: an agent
            whose process is gone reads ``dead`` and one past its heartbeat
            window reads ``stale`` (fr_khonliang-bus_7bf5ce84). Pass
            ``probe=true`` to additionally send each up-looking agent an active
            WS health-ping; one that doesn't answer is reported ``unreachable``
            (a wedged process). Probing is bounded + per-agent-timed, but costs a
            round-trip per agent, so it defaults off.

            Also surfaces ``autostart_failed`` entries — agents installed in
            the bus catalog but whose autostart attempt failed at boot
            (per fr_khonliang-bus_fc904c3e). These rows carry an
            ``autostart_error`` field with the failure reason.
            """
            services = adapter._get("/v1/services", params={"probe": probe})
            if not services:
                return "no agents registered"
            lines = []
            for svc in services:
                status_str = svc.get("status", "unknown")
                if status_str == "healthy":
                    marker = "✓"
                elif status_str == "stale":
                    marker = "~"
                elif status_str == "unreachable":
                    marker = "?"
                elif status_str == "autostart_failed":
                    marker = "⚠"
                else:
                    marker = "✗"
                line = (
                    f"  {marker} {svc['id']} (v{svc.get('version', '?') or '?'}, "
                    f"{svc.get('skill_count', 0)} skills)"
                )
                if status_str == "autostart_failed":
                    line += f" [autostart_failed: {svc.get('autostart_error', '')}]"
                lines.append(line)
            return "=== AGENTS ===\n" + "\n".join(lines)

        @mcp.tool()
        async def bus_welcome(detail: str = "brief") -> str:
            """One-call cold-start discovery of the khonliang platform.

            For a fresh Claude session (or any cold-context caller): returns
            platform identity + per-agent {role, mission, skills, state} +
            ``suggested_next`` hints so the response is a runnable decision
            tree, not just data. Closes ``fr_khonliang-bus_37498850``.

            Args:
                detail: ``"brief"`` (default) for role + state + skill_count
                    per agent; ``"full"`` for mission + full skills list +
                    editorial fields (boundaries, entry_points, guide_skill).

            Use case (load-bearing): an LLM that wants a skill on a
            cataloged-but-dead agent sees ``state="cataloged_dead"`` and the
            ``suggested_next`` hint telling it to ``bus_start_agent(...)``
            first. No CLAUDE.md spelunking required to bootstrap.
            """
            w = adapter._get("/v1/welcome", params={"detail": detail})
            # ``_get`` returns None on any HTTP/transport failure; guard so a
            # transient error surfaces as a readable message rather than an
            # AttributeError on the next ``.get`` (mirrors bus_diagnose).
            if not isinstance(w, dict):
                return f"unexpected response: {w!r}"
            lines = []
            p = w.get("platform", {})
            lines.append(
                f"=== {p.get('name', 'platform')} "
                f"(schema_v{p.get('schema_version', '?')}, "
                f"up {p.get('bus_uptime_s', 0)}s) ==="
            )
            if p.get("identity"):
                lines.append(p["identity"])
            # The bus as a first-class catalog entry (fr_khonliang-bus_6638f4dc).
            b = w.get("bus")
            if isinstance(b, dict):
                lines.append("")
                lines.append(
                    f"BUS: {b.get('identity', 'khonliang-bus')} "
                    f"[{b.get('state', '?')}] ({b.get('skill_count', 0)} skills)"
                )
                if b.get("role"):
                    lines.append(f"  role: {b['role']}")
                if detail == "full":
                    for cat, names in (b.get("skills_by_category") or {}).items():
                        lines.append(f"  {cat}: {', '.join(names)}")
                    if b.get("boundaries"):
                        lines.append(f"  boundaries: {b['boundaries']}")
            lines.append("")
            lines.append("AGENTS:")
            for a in w.get("agents", []):
                state_mark = {
                    "healthy": "✓",
                    "stale": "~",
                    "unhealthy": "!",
                    "dead": "✗",
                    "cataloged_dead": "○",
                    "autostart_failed": "✗",
                    "deregistered": "·",
                    "lazy_eligible": "z",  # dormant; launches on first skill call
                }.get(a.get("state"), "?")
                line = (
                    f"  {state_mark} {a['agent_id']} "
                    f"[{a.get('state', '?')}] "
                    f"— {a.get('role') or '(no role)'} "
                    f"({a.get('skill_count', 0)} skills)"
                )
                lines.append(line)
                if detail == "full" and a.get("mission"):
                    lines.append(f"      mission: {a['mission']}")
                if a.get("autostart_error"):
                    lines.append(f"      autostart_error: {a['autostart_error']}")
            if w.get("suggested_next"):
                lines.append("")
                lines.append("SUGGESTED NEXT:")
                for s in w["suggested_next"]:
                    lines.append(f"  - {s}")
            return "\n".join(lines)

        @mcp.tool()
        async def bus_agent_provenance(agent_id: str) -> str:
            """Show what process is serving ``agent_id`` and whether it matches
            the canonical install.

            Surfaces the canonical-vs-ad-hoc distinction
            (``fr_khonliang-bus_aa096048``). Reads the runtime registration
            (carrying bus-lib's launch_spec / launch_info handshake) and
            joins it against ``installed_agents``.

            Returns one of four registration_type values:
              - ``canonical``: launch_spec matches installed_agents exactly.
              - ``adhoc``: launch_spec diverges (different cwd, config, args,
                or executable) — e.g. a dev-launched process serving a
                production agent_id.
              - ``unknown``: agent registered but pre-PR#24 bus-lib — can't
                compare.
              - ``none``: agent is not currently registered.
            """
            p = adapter._get(f"/v1/agent/{agent_id}/provenance")
            lines = [f"agent: {p['agent_id']}", f"registration_type: {p['registration_type']}"]
            if p.get("match") is not None:
                lines.append(f"match: {p['match']}")
            proc = p.get("process") or {}
            if proc:
                lines.append(
                    f"process: pid={proc.get('pid')} "
                    f"exec={proc.get('executable')} "
                    f"cwd={proc.get('cwd')}"
                )
            code = p.get("code") or {}
            if code:
                commit = (code.get("commit_sha") or "")[:8] or "?"
                dirty_marker = "*" if code.get("dirty") else ""
                lines.append(
                    f"code: {commit}{dirty_marker} on {code.get('branch') or '?'}"
                )
            canonical = p.get("canonical_install")
            if canonical:
                lines.append(
                    f"canonical: {canonical.get('command')} "
                    f"@ {canonical.get('cwd')}"
                )
            else:
                lines.append("canonical: (not installed)")
            for note in p.get("notes", []):
                lines.append(f"note: {note}")
            return "\n".join(lines)

        @mcp.tool()
        async def bus_status() -> str:
            """Platform status: agent counts, skill counts, flow availability."""
            s = adapter._get("/v1/status")
            lines = [
                f"agents: {s['registered_agents']} registered "
                f"({s['healthy']} healthy, {s['unhealthy']} unhealthy)",
                f"installed: {s['installed_agents']}",
                f"skills: {s['total_skills']}",
                f"flows: {s['available_flows']} available, "
                f"{s['unavailable_flows']} unavailable",
            ]
            return "\n".join(lines)

        @mcp.tool()
        async def bus_diagnose(agent_id: str, detail: str = "brief") -> str:
            """Probe an agent and report a verdict on its current state.

            Disambiguates four common failure modes from one call:

            - ``ok`` — agent is registered, reachable, responding.
            - ``crashed`` — registered but process is gone and WebSocket
              is down.
            - ``agent_wedged`` — process or WebSocket is alive but the
              health probe times out or errors. Usually wants
              ``bus_restart_agent``.
            - ``not_registered`` — bus has no record of this agent.

            Use this BEFORE retrying a skill that just failed to figure
            out whether the agent needs restarting, whether the bus
            forgot it, or whether the failure was elsewhere
            (fr_khonliang-bus_8fe376c7). The returned ``recommendation``
            quotes the exact bus command to run next.

            v1 reports bus-side state only. Adapter-side routing sync,
            agent-internal worker state, and recent logs are deferred to
            follow-up FRs.

            Args:
                agent_id: The agent to diagnose (e.g. ``reviewer-primary``).
                detail: ``brief`` (default) or ``full`` — accepted for API
                    stability; v1 returns the same shape for both.

            Returns a multi-line summary with the verdict, recommendation,
            and the underlying registry / health-probe fields.
            """
            # ``_get`` is sync httpx; wrap with ``to_thread`` so a wedged-agent
            # probe (up to bus.diagnose's 5s WS timeout) doesn't pin the MCP
            # event loop. Other bus_* tools have the same shape but smaller
            # latency tails; collapsing them all to async is a separate FR.
            d = await asyncio.to_thread(
                adapter._get, f"/v1/diagnose/{agent_id}", params={"detail": detail}
            )
            if not isinstance(d, dict):
                return f"unexpected response: {d!r}"
            reg = d.get("bus_registry") or {}
            probe = d.get("health_probe") or {}
            lines = [
                f"agent_id: {d.get('agent_id')}",
                f"verdict: {d.get('verdict')}",
                f"recommendation: {d.get('recommendation')}",
                f"pid: {d.get('pid')}",
                f"bus_registry: registered={reg.get('registered')} "
                f"skill_count={reg.get('skill_count')} "
                f"last_heartbeat={reg.get('last_heartbeat')}",
                f"health_probe: ok={probe.get('ok')} "
                f"latency_ms={probe.get('latency_ms')} "
                f"error={probe.get('error')}",
            ]
            return "\n".join(lines)

        @mcp.tool()
        async def bus_matrix() -> str:
            """Interaction matrix: agents, solo skills, collaborative flows."""
            m = adapter._get("/v1/matrix")
            lines = ["=== AGENTS ==="]
            for aid, info in m.get("agents", {}).items():
                lines.append(
                    f"  {aid} ({info['agent_type']} v{info.get('version', '?')}) "
                    f"— {info['solo_skills']} skills [{info['status']}]"
                )
            lines.append("")
            lines.append("=== COLLABORATIONS ===")
            for collab in m.get("collaborations", []):
                reqs = ", ".join(f"{k}{v}" for k, v in collab.get("requires", {}).items())
                status = "✓" if collab["status"] == "available" else "✗"
                # Show the fitted (callable) name only when the flow tool is
                # actually registered this session; otherwise the raw name —
                # never a fitted alias that no call_tool can resolve (unavailable
                # flows, or available-but-not-yet-refreshed ones).
                fitted = adapter._fit_tool_name(collab["name"])
                name = fitted if fitted in adapter._flow_tools else collab["name"]
                line = f"  {status} {name} [{reqs}]"
                if collab.get("unmet"):
                    line += f" — {'; '.join(collab['unmet'])}"
                lines.append(line)
            return "\n".join(lines)

        @mcp.tool()
        async def bus_flows() -> str:
            """List available and unavailable collaborative flows with diagnostics."""
            f = adapter._get("/v1/flows")
            lines = []
            if f.get("available"):
                lines.append("=== AVAILABLE ===")
                for flow in f["available"]:
                    reqs = ", ".join(f"{k}{v}" for k, v in flow.get("requires", {}).items())
                    # Report the actually-registered tool name. For a capped
                    # long name that's the fitted alias; but only if it's truly
                    # registered (flow tools aren't refreshed post-start, so a
                    # newly-available flow may be in /v1/flows yet have no tool
                    # this session) — otherwise show the raw name rather than a
                    # fitted alias that call_tool can't resolve.
                    fitted = adapter._fit_tool_name(flow["name"])
                    name = fitted if fitted in adapter._flow_tools else flow["name"]
                    lines.append(f"  {name} [{reqs}] — {flow.get('description', '')}")
            if f.get("unavailable"):
                lines.append("=== UNAVAILABLE ===")
                for flow in f["unavailable"]:
                    lines.append(f"  {flow['name']} — {'; '.join(flow.get('unmet', []))}")
            return "\n".join(lines) if lines else "no flows declared"

        @mcp.tool()
        async def bus_topics(prefix: str = "", limit: int = 200) -> str:
            """Catalog every topic ever published on the bus.

            Mirrors ``bus_skills`` / ``bus_flows`` for the event
            surface so a session can discover canonical topic strings
            for ``bus_wait_for_event`` without reading source. Closes
            fr_bus_7b2d41d2 (surfaced by dog_ce53165f).

            Args:
                prefix: Optional namespace filter — case-sensitive
                    literal-match prefix (e.g. ``"github."``,
                    ``"pr."``, ``"bus."``). Glob metacharacters in
                    the prefix are bracket-escaped before the SQL
                    runs, so a prefix containing ``*`` / ``?`` /
                    ``[`` matches verbatim rather than as a pattern.
                    Empty matches all.
                limit: Cap on rows returned (default 200), ordered by
                    last-fired DESC so the most recently active topics
                    come first.

            Returns one line per topic with
            ``count``, ``last_fired_at``, and the producer agents that
            have ever fired it.
            """
            params = {"limit": limit}
            if prefix:
                params["prefix"] = prefix
            rows = adapter._get("/v1/topics", params=params) or []
            if not rows:
                hint = f" matching prefix={prefix!r}" if prefix else ""
                return f"no topics{hint}"
            lines = []
            for r in rows:
                # ``producers`` may contain comma-bearing values
                # (sources are unconstrained strings; the DB layer
                # round-trips them as a JSON array via
                # ``json_group_array`` so any byte is preserved
                # without separator collision risk). Render each
                # entry quoted via ``json.dumps`` so the human-
                # facing output is also unambiguous — a producer
                # like ``agent,with,commas`` shows as
                # ``["agent,with,commas"]`` instead of being
                # mistaken for three producers.
                producers_list = r.get("producers") or []
                producers = json.dumps(producers_list) if producers_list else "[]"
                lines.append(
                    f"  {r['topic']} (n={r['count']}, last={r['last_fired_at']}, "
                    f"producers={producers})"
                )
            return "\n".join(lines)

        @mcp.tool()
        async def bus_wait_for_event(
            topics: str = "",
            subscriber_id: str = "claude-mcp",
            timeout: float = 30.0,
            cursor: str = "",
        ) -> str:
            """Long-poll for the next bus event matching ``topics``.

            Inverts polling: instead of Claude calling ``bus_events``
            repeatedly, Claude opens this tool and the bus holds the
            connection until a matching event fires (or timeout).

            Args:
                topics: Comma-separated topic names. Empty = match any topic.
                subscriber_id: Stable ID so the bus doesn't re-deliver
                    the same event across wait calls. Default "claude-mcp".
                timeout: Max seconds to wait (default 30).
                cursor: Where to start matching from. ``""`` (default)
                    replays unacked history (legacy semantics — a fresh
                    subscriber sees retained backlog). ``"now"`` /
                    ``"latest"`` snapshot the current high-water mark
                    and only return events published after this call
                    begins; useful for "wake me when the next thing
                    happens" without draining backlog one-event-per-call.
                    Per-call floor; not persisted.

            Returns a string describing the event or "timeout".
            """
            topic_list = [t.strip() for t in topics.split(",") if t.strip()] if topics else []
            # Add a 5-second buffer to the HTTP transport timeout so the server
            # always has room to return its graceful {"status":"timeout"} before
            # the HTTP client fires its own timeout.
            result = await adapter._async_post(
                "/v1/wait",
                {
                    "topics": topic_list,
                    "subscriber_id": subscriber_id,
                    "timeout": timeout,
                    "ack_on_return": True,
                    "cursor": cursor,
                },
                http_timeout=timeout + 5,
            )
            if result.get("error"):
                return f"bus error: {result['error']}"
            # Use the subscriber_id the server returned (it may have
            # generated one if the caller passed an empty string).
            returned_sid = result.get("subscriber_id", subscriber_id)
            if result.get("status") == "timeout":
                return f"timeout after {timeout}s (subscriber={returned_sid})"
            event = result.get("event") or {}
            payload = event.get("payload")
            try:
                payload_str = json.dumps(payload, indent=2) if not isinstance(payload, str) else payload
            except (TypeError, ValueError):
                payload_str = str(payload)
            return (
                f"event id={event.get('id', '?')} topic={event.get('topic', '?')} "
                f"source={event.get('source', '?')} at={event.get('created_at', '?')}\n"
                f"{payload_str}"
            )

        @mcp.tool()
        async def bus_trace(trace_id: str) -> str:
            """Query execution trace for a request or flow."""
            steps = adapter._get(f"/v1/trace/{trace_id}")
            if not steps:
                return f"no trace found for {trace_id}"
            lines = [f"trace: {trace_id}"]
            for step in steps:
                dur = f"{step['duration_ms']}ms" if step.get("duration_ms") else "..."
                err = f" — {step['error']}" if step.get("error") else ""
                lines.append(
                    f"  step {step['step']}: {step.get('agent_id', '?')}.{step.get('operation', '?')} "
                    f"[{step.get('status', 'pending')} {dur}]{err}"
                )
            return "\n".join(lines)

        @mcp.tool()
        async def bus_start_agent(agent_id: str, ctx: Context | None = None) -> str:
            """Start an installed agent. Idempotent — returns 'already_running' if up.

            Thin wrapper over POST /v1/install/{id}/start. The bus owns
            subprocess spawning and registration tracking; this tool just
            triggers it and formats the structured response.

            After the start completes, adapter refreshes its skill-tool
            registry (the agent may advertise new skills) and fires
            ``tools/list_changed`` so the MCP client re-lists tools.
            """
            result = await adapter._lifecycle_post(agent_id, "start")
            response = _format_lifecycle("start", agent_id, result)
            await adapter._refresh_and_notify(ctx)
            return response

        @mcp.tool()
        async def bus_stop_agent(agent_id: str, ctx: Context | None = None) -> str:
            """Stop a running agent and deregister it from the bus.

            Thin wrapper over POST /v1/install/{id}/stop. Refreshes the
            adapter's skill-tool registry afterwards (the stopped agent's
            tools go away) and fires ``tools/list_changed``.
            """
            result = await adapter._lifecycle_post(agent_id, "stop")
            response = _format_lifecycle("stop", agent_id, result)
            await adapter._refresh_and_notify(ctx)
            return response

        @mcp.tool()
        async def bus_restart_agent(agent_id: str, ctx: Context | None = None) -> str:
            """Restart an agent (stop + start). Returns final status and new pid.

            Useful for picking up code changes without external supervision.
            Thin wrapper over POST /v1/install/{id}/restart. Refreshes the
            adapter's skill-tool registry afterwards (restarted agents may
            advertise new or different skills after a code change) and
            fires ``tools/list_changed``.
            """
            result = await adapter._lifecycle_post(agent_id, "restart")
            response = _format_lifecycle("restart", agent_id, result)
            await adapter._refresh_and_notify(ctx)
            return response

        @mcp.tool()
        async def bus_refresh_skills(ctx: Context | None = None) -> str:
            """Refresh the adapter's skill-tool registry against current bus state.

            Closes a loop: when an agent restarts outside the MCP lifecycle
            surface (e.g. manual respawn in an iTerm pane) and registers
            new skills, MCP clients don't see them until this refresh runs.
            Normally called automatically after ``bus_start_agent`` /
            ``bus_stop_agent`` / ``bus_restart_agent``; expose it as a
            manual escape hatch for external-lifecycle cases.

            Returns a summary of added/removed tools.
            """
            diff = await adapter.refresh_skills()
            if ctx is not None and (diff["added"] or diff["removed"]):
                await adapter._notify_list_changed(ctx)
            added = len(diff["added"])
            removed = len(diff["removed"])
            if not (added or removed):
                return "no changes"
            parts = []
            if added:
                parts.append(f"+{added}: {', '.join(diff['added'])}")
            if removed:
                parts.append(f"-{removed}: {', '.join(diff['removed'])}")
            return " | ".join(parts)

        @mcp.tool()
        async def bus_force_resync(agent_id: str, ctx: Context | None = None) -> str:
            """Force the MCP client to re-sync its tool list for one agent.

            Targeted recovery for when an agent's skills changed (it restarted /
            re-registered outside the MCP lifecycle) but the client's tool list
            is stale. Reconciles just ``agent_id``'s skill tools against the bus,
            then re-emits ``tools/list_changed`` UNCONDITIONALLY — even when
            nothing changed — to re-poke a client that missed an earlier
            notification (the friction in fr_khonliang-bus_e933e5d4 /
            dog_6b284884). Use ``bus_refresh_skills`` for a fleet-wide refresh.

            Caveats (fr_khonliang-bus_20f98355): MCP's ``tools/list_changed`` is
            GLOBAL — the diff is scoped to ``agent_id`` but the notification asks
            the client to re-list ALL tools. ``resynced`` means the notification
            was sent, not that the client re-fetched (the protocol/library
            exposes no re-fetch confirmation).
            """
            diff = await adapter._resync_agent(agent_id)
            if diff.get("error"):
                return f"force_resync {agent_id}: failed — {diff['error']}"
            resynced = await adapter._notify_list_changed(ctx) if ctx is not None else False
            lines = [
                f"force_resync {agent_id}: resynced={resynced} "
                f"({diff['before_count']} -> {diff['after_count']} agent tools)"
            ]
            if diff["added"]:
                lines.append(f"  +{len(diff['added'])}: {', '.join(diff['added'])}")
            if diff["removed"]:
                lines.append(f"  -{len(diff['removed'])}: {', '.join(diff['removed'])}")
            if diff.get("updated"):
                lines.append(f"  ~{len(diff['updated'])} metadata: {', '.join(diff['updated'])}")
            if not diff["added"] and not diff["removed"] and not diff.get("updated"):
                if resynced:
                    lines.append("  no tool changes; re-emitted tools/list_changed to re-poke the client")
                else:
                    lines.append("  no tool changes; tools/list_changed NOT sent (no client session)")
            return "\n".join(lines)

        # -- outbound webhook management (fronts /v1/webhooks/manage/*) --

        def _webhook_problem(resp: Any) -> str | None:
            """Return an error string if ``resp`` is a route failure, else None.

            The management routes raise ``HTTPException`` → FastAPI renders
            ``{"detail": ...}``; ``_async_post`` surfaces transport failures as
            ``{"error": ...}``. Success envelopes from the primitives never
            carry either key, so the presence of one marks a problem.
            """
            if not isinstance(resp, dict):
                return f"unexpected response: {resp!r}"
            msg = resp.get("detail") or resp.get("error")
            return str(msg) if msg else None

        def _fmt_orphans(orphans: list | None) -> str:
            n = len(orphans or [])
            return f" ⚠ {n} orphan hook(s)" if n else ""

        def _fmt_install_result(r: dict) -> str:
            action = r.get("action", "?")
            line = f"{r.get('repo', '?')}: {action}"
            if r.get("hook_id") is not None:
                line += f" hook_id={r['hook_id']}"
            if r.get("drift_fields"):
                line += f" drift={','.join(r['drift_fields'])}"
            if r.get("duplicate_ids"):
                line += f" duplicate_ids={','.join(map(str, r['duplicate_ids']))}"
            if r.get("force_patched"):
                line += " force_patched"
            if r.get("error"):
                line += f" error={r['error']}"
            line += _fmt_orphans(r.get("orphans"))
            return line

        @mcp.tool()
        async def bus_webhook_install(repo: str, dry_run: bool = False) -> str:
            """Install / repair the canonical GitHub webhook on ``repo``.

            Drift-detects the existing hook and SKIP/PATCH/CREATEs as needed,
            resolving the public bus URL + secret + admin token from bus config
            (fr_khonliang-bus_e3b15e88). Two-or-more active hooks on the URL is
            reported as ``duplicate`` (manual collapse). Any leftover orphan
            hooks (canonical path, stale host) are surfaced for cleanup even on
            a clean repo. ``dry_run`` reports the would-be action without
            mutating. Requires the bus's webhook-admin opt-in.
            """
            resp = await adapter._async_post(
                "/v1/webhooks/manage/install", {"repo": repo, "dry_run": dry_run}
            )
            problem = _webhook_problem(resp)
            return f"install {repo}: {problem}" if problem else f"install {_fmt_install_result(resp)}"

        @mcp.tool()
        async def bus_webhook_audit(repo: str) -> str:
            """Read-only audit of ``repo``'s canonical webhook.

            Reports the match kind (ok/missing/drift/duplicate), the most
            recent delivery's status code (informational), and any orphan
            hooks. No mutations. Requires the bus's webhook-admin opt-in.
            """
            resp = await adapter._async_post("/v1/webhooks/manage/audit", {"repo": repo})
            problem = _webhook_problem(resp)
            if problem:
                return f"audit {repo}: {problem}"
            line = f"audit {resp.get('repo', repo)}: {resp.get('kind', '?')}"
            if resp.get("hook_id") is not None:
                line += f" hook_id={resp['hook_id']}"
            if resp.get("drift_fields"):
                line += f" drift={','.join(resp['drift_fields'])}"
            if resp.get("last_response_code") is not None:
                line += f" last={resp['last_response_code']}"
            line += _fmt_orphans(resp.get("orphans"))
            return line

        @mcp.tool()
        async def bus_webhook_repair(repo: str) -> str:
            """Force-PATCH ``repo``'s canonical webhook (incl. secret rotation).

            Unlike ``bus_webhook_install``, repairs even a shape-clean hook so a
            rotated secret lands (GitHub redacts the stored secret, so drift
            detection can't see a stale one). Requires the webhook-admin opt-in.
            """
            resp = await adapter._async_post("/v1/webhooks/manage/repair", {"repo": repo})
            problem = _webhook_problem(resp)
            return f"repair {repo}: {problem}" if problem else f"repair {_fmt_install_result(resp)}"

        @mcp.tool()
        async def bus_webhook_install_fleet(
            prefix: str = "khonliang-", owner: str = "", dry_run: bool = False
        ) -> str:
            """Install the canonical webhook across every ``owner/<prefix>*`` repo.

            ``owner`` defaults to the bus config's ``github_owner``. An empty
            fleet (no repos match) is an explicit error (likely a token-scope /
            prefix mismatch). ``dry_run`` previews. Requires the webhook-admin
            opt-in.
            """
            body: dict = {"prefix": prefix, "dry_run": dry_run}
            if owner:
                body["owner"] = owner
            resp = await adapter._async_post("/v1/webhooks/manage/install_fleet", body)
            problem = _webhook_problem(resp)
            if problem:
                return f"install_fleet: {problem}"
            summary = resp.get("summary", {})
            head = "install_fleet " + ", ".join(f"{k}={v}" for k, v in summary.items())
            lines = [head] + [f"  {_fmt_install_result(r)}" for r in resp.get("results", [])]
            return "\n".join(lines)

        @mcp.tool()
        async def bus_webhook_audit_fleet(prefix: str = "khonliang-", owner: str = "") -> str:
            """Read-only audit across every ``owner/<prefix>*`` repo.

            ``owner`` defaults to ``github_owner`` in bus config. Requires the
            webhook-admin opt-in.
            """
            body: dict = {"prefix": prefix}
            if owner:
                body["owner"] = owner
            resp = await adapter._async_post("/v1/webhooks/manage/audit_fleet", body)
            problem = _webhook_problem(resp)
            if problem:
                return f"audit_fleet: {problem}"
            summary = resp.get("summary", {})
            head = "audit_fleet " + ", ".join(f"{k}={v}" for k, v in summary.items())
            lines = [head]
            for a in resp.get("audits", []):
                line = f"  {a.get('repo', '?')}: {a.get('kind', '?')}"
                if a.get("last_response_code") is not None:
                    line += f" last={a['last_response_code']}"
                line += _fmt_orphans(a.get("orphans"))
                lines.append(line)
            for e in resp.get("errors", []):
                lines.append(f"  {e.get('repo', '?')}: error={e.get('error', '')}")
            return "\n".join(lines)

        @mcp.tool()
        async def bus_webhook_check_funnel() -> str:
            """Probe the configured public webhook URL for bus reachability.

            Token-free, side-effect-free: POSTs a deliberately-invalid body to
            the bus's own ``/v1/webhooks/github`` (rejected pre-publish). A bus
            rejection (400/401/503 + JSON error) reads as reachable; 404 /
            connect-refused / timeout means a mispointed URL, down tunnel, or
            down bus. Closes the URL-reachability gap (bug_khonliang-bus_20dda1cd
            / _1064a609).
            """
            # Read the body regardless of status: the route returns an
            # intentional 400 {"detail": ...} for a config error (unset /
            # invalid github_webhook_public_url). adapter._async_get raises on
            # 4xx → None, which would mislabel that as "bus unreachable", so go
            # through the raw client here to preserve the diagnostic.
            try:
                r = await adapter._async_http.get(
                    f"{adapter.bus_url}/v1/webhooks/manage/check_funnel"
                )
            except Exception as e:
                return f"check_funnel: failed — bus unreachable ({e})"
            try:
                resp = r.json()
            except Exception:
                return f"check_funnel: failed — HTTP {r.status_code} (non-JSON body)"
            if not isinstance(resp, dict):
                return f"check_funnel: unexpected response {resp!r}"
            if resp.get("detail"):
                return f"check_funnel: {resp['detail']}"
            line = f"check_funnel {resp.get('url', '?')}: reachable={resp.get('reachable')}"
            if resp.get("status_code") is not None:
                line += f" status={resp['status_code']}"
            if resp.get("error"):
                line += f" error={resp['error']}"
            return line

        @mcp.tool()
        async def bus_skills(agent_id: str = "") -> str:
            """List skills. Optionally filter by agent_id.

            ``agent_id='bus'`` returns the bus's OWN tool catalog — the bus is a
            first-class participant in its own catalog (fr_khonliang-bus_6638f4dc).
            ``bus`` is a reserved agent id (the bus rejects real agents claiming
            it), so this is unambiguously the built-in tool list, served from the
            adapter's actually-registered ``bus_*`` tools (the source of truth) so
            it can never drift from what's callable.
            """
            if agent_id == "bus":
                tools = await mcp.list_tools()
                # Built-in bus tools are those NOT tracked in _registered_tools
                # (which holds only agent-skill + flow tools). A ``bus_``-prefix
                # filter alone would wrongly include an agent whose id starts with
                # ``bus_`` (its skill tools are ``bus_worker.skill``); excluding
                # _registered_tools is the precise built-in-vs-agent discriminator.
                def _first_line(desc: str | None) -> str:
                    lines = (desc or "").strip().splitlines()
                    return lines[0] if lines else ""  # guard whitespace-only descs

                bus_tools = sorted(
                    (t.name, _first_line(t.description))
                    for t in tools
                    if t.name.startswith("bus_") and t.name not in adapter._registered_tools
                )
                if not bus_tools:
                    return "no skills registered"
                lines = ["\n  bus:"]
                lines += [f"    {name} — {desc}" for name, desc in bus_tools]
                return "\n".join(lines).strip()
            params = {"agent_id": agent_id} if agent_id else {}
            skills = adapter._get("/v1/skills", params=params)
            if not skills:
                return "no skills registered"
            lines = []
            current_agent = ""
            for s in skills:
                if s["agent_id"] != current_agent:
                    current_agent = s["agent_id"]
                    lines.append(f"\n  {current_agent}:")
                # When the callable tool name was capped to fit the API limit,
                # show it so the caller invokes the right name (not agent.skill).
                # Only when the fitted tool is ACTUALLY registered — /v1/skills
                # lists every agent, but registration filters to healthy ones, so
                # a long skill on an unhealthy agent has no callable tool.
                raw = f"{s['agent_id']}.{s['name']}"
                fitted = adapter._fit_tool_name(raw)
                handle = (
                    f"  [tool: {fitted}]"
                    if fitted != raw and fitted in adapter._registered_tools
                    else ""
                )
                lines.append(f"    {s['name']} — {s.get('description', '')}{handle}")
            return "\n".join(lines).strip()

        @mcp.tool()
        async def bus_feedback(
            agent_id: str = "",
            kind: str = "",
            status: str = "open",
            since: str = "",
            limit: int = 20,
        ) -> str:
            """Query structured agent feedback reports."""
            reports = adapter._get(
                "/v1/feedback",
                params={
                    "agent_id": agent_id,
                    "kind": kind,
                    "status": status,
                    "since": since,
                    "limit": limit,
                },
            )
            return json.dumps(reports or [], indent=2)

        @mcp.tool()
        async def bus_learnings_save(
            agent_type: str,
            role: str,
            model: str,
            learning: str,
            confidence: float = 0.7,
            context: str = "",
        ) -> str:
            """Persist an operational learning for an (agent_type, role, model).

            Learnings are earned-through-experience instructions that agents load
            into their role prompts on startup (fr_khonliang-bus_ffd4cf00). Use
            this to record an insight an operator/session observed (source=
            operator). Re-saving the same learning reinforces it (bumps
            confidence + sample_count) rather than duplicating.
            """
            result = await adapter._async_post(
                "/v1/learnings",
                {
                    "agent_type": agent_type, "role": role, "model": model,
                    "learning": learning, "confidence": confidence,
                    "context": context, "source": "operator",
                },
            )
            return json.dumps(result or {"error": "no response"}, indent=2)

        @mcp.tool()
        async def bus_learnings_list(
            agent_type: str = "",
            role: str = "",
            model: str = "",
            limit: int = 50,
        ) -> str:
            """List persisted learnings, optionally filtered by agent_type / role
            / model (fr_khonliang-bus_ffd4cf00)."""
            rows = adapter._get(
                "/v1/learnings",
                params={"agent_type": agent_type, "role": role, "model": model, "limit": limit},
            )
            return json.dumps(rows or [], indent=2)

        @mcp.tool()
        async def bus_logs_query(
            agent_id: str = "",
            since: float = 0.0,
            until: float | None = None,
            level: str = "",
            pattern: str = "",
            limit: int = 200,
        ) -> str:
            """Query raw fleet logs via the log agent (fr_khonliang-bus_70862caa).

            Filters: agent_id, time window (epoch seconds), level
            (DEBUG..CRITICAL), substring pattern. Newest first. When the log
            agent is down the bus returns a clear unreachable verdict with the
            raw-file fallback path — never a silent empty result.
            """
            params: dict = {
                "agent_id": agent_id, "since": since, "level": level,
                "pattern": pattern, "limit": limit,
            }
            if until is not None:
                params["until"] = until
            # Raw request (not _get) so the 503 limp verdict's detail survives —
            # same rationale as bus_webhook_check_funnel.
            try:
                r = await adapter._async_http.get(
                    f"{adapter.bus_url}/v1/logs/query", params=params
                )
            except httpx.HTTPError as e:
                return json.dumps({"error": f"bus unreachable: {e}"}, indent=2)
            try:
                body = r.json()
            except ValueError:
                body = {"error": r.text[:500]}
            return json.dumps(body, indent=2)

        @mcp.tool()
        async def bus_logs_distill(
            agent_id: str = "",
            since: float = 0.0,
            until: float | None = None,
            transforms: str = "",
            detail: str = "brief",
        ) -> str:
            """Distilled fleet-log summary via the distill agent
            (fr_khonliang-bus_331fadc8): error clusters, traceback dedup with
            verbatim first occurrences, per-skill latency transitions,
            per-agent rate anomalies, cross-agent coincidence correlations,
            reduction ratio.

            Window: agent_id + since/until (epoch seconds). ``transforms`` is
            a comma-separated subset of error_cluster,traceback_dedup,
            latency_transition,anomaly,correlation (default: all). A
            transform whose signal isn't in the window (e.g. no parsable
            durations, a single-agent window) reports itself in ``errors``
            rather than an empty-but-plausible field. ``detail``:
            compact=hashes+counts, brief=capped samples, full=verbatim.
            Best-effort acceleration — when distill is down the verdict
            points at bus_logs_query (raw is always the floor).
            """
            params: dict = {
                "agent_id": agent_id, "since": since,
                "transforms": transforms, "detail": detail,
            }
            if until is not None:
                params["until"] = until
            # Raw request (not _get) so the 503 limp verdict's detail survives —
            # same rationale as bus_logs_query.
            try:
                r = await adapter._async_http.get(
                    f"{adapter.bus_url}/v1/logs/distill", params=params
                )
            except httpx.HTTPError as e:
                return json.dumps({"error": f"bus unreachable: {e}"}, indent=2)
            try:
                body = r.json()
            except ValueError:
                body = {"error": r.text[:500]}
            return json.dumps(body, indent=2)

        # Read-side ``bus_artifact_*`` MCP tools were retired with
        # khonliang-store Phase 4c (`fr_khonliang-bus_9151395d`).
        # The store agent now owns the canonical artifact read
        # surface — operators reach the same data through
        # ``store-primary.artifact_list / .artifact_metadata /
        # .artifact_get / .artifact_head / .artifact_tail /
        # .artifact_grep / .artifact_excerpt`` (registered
        # dynamically by ``_register_skill_tools`` from the
        # ``store-primary`` agent's skill list). The bus's
        # ``/v1/artifacts/*`` HTTP routes stay reachable so
        # ``khonliang-store``'s composite read fallback
        # (``BusBackedArtifactStore``) keeps working until
        # operators have finished the migration via
        # ``store-primary.artifact_migrate_from_bus``.
        #
        # ``bus_artifact_distill`` and ``bus_artifact_distill_many``
        # below are NOT part of this deprecation — they create new
        # artifacts, which store doesn't have an equivalent skill
        # for yet (Phase 5 territory).

        @mcp.tool()
        async def bus_artifact_distill(
            id: str,
            mode: str = "brief",
            purpose: str = "",
            max_chars: int = 4000,
            cache: bool = True,
            cache_ttl_seconds: int | None = None,
        ) -> str:
            """Create and return a bounded distillation artifact.

            Distillation is deterministic for a given
            ``(source, mode, purpose, max_chars)``; when ``cache`` is True
            (default) a matching non-expired prior result is returned in
            place of a fresh artifact.

            ``cache_ttl_seconds`` applies at creation time only: on a cache
            miss the freshly stored artifact's ``ttl`` is set to that many
            seconds from now. On a cache hit the existing entry's TTL is
            returned as-is — the caller's ``cache_ttl_seconds`` is *not*
            retroactively narrowed onto an existing forever-cached entry.
            Callers needing a guaranteed-fresh artifact or a tight TTL on
            the stored row must pass ``cache=False``.
            """
            result = await adapter._async_post(
                f"/v1/artifacts/{id}/distill",
                {
                    "mode": mode,
                    "purpose": purpose,
                    "max_chars": max_chars,
                    "cache": cache,
                    "cache_ttl_seconds": cache_ttl_seconds,
                },
            )
            return json.dumps(result, indent=2)

        @mcp.tool()
        async def bus_artifact_distill_many(
            ids: str,
            purpose: str = "",
            max_chars: int = 8000,
        ) -> str:
            """Distill several artifacts. Pass ids as comma-separated artifact IDs."""
            artifact_ids = [i.strip() for i in ids.split(",") if i.strip()]
            result = await adapter._async_post(
                "/v1/artifacts/distill_many",
                {"ids": artifact_ids, "purpose": purpose, "max_chars": max_chars},
            )
            return json.dumps(result, indent=2)

    def _register_skill_tools(self) -> None:
        """Generate an @mcp.tool for each registered agent skill."""
        services = self._get("/v1/services")
        for svc in (services or []):
            if svc["status"] != "healthy":
                continue
            agent_id = svc["id"]
            for skill_name in svc.get("skills", []):
                self._register_one_skill(agent_id, skill_name)

    # ------------------------------------------------------------------
    # Dynamic refresh — pick up new skills when agents reload
    # ------------------------------------------------------------------

    async def refresh_skills(self) -> dict[str, list[str]]:
        """Reconcile the MCP tool registry against current bus state.

        Queries ``/v1/services``, computes the diff against the set of
        currently-registered skill tools, and:

        - Adds an ``@mcp.tool`` for each new skill (via ``_register_one_skill``)
        - Removes the ``@mcp.tool`` for each skill whose agent went away

        Returns ``{"added": [tool_name, ...], "removed": [tool_name, ...]}``.

        Does NOT fire ``tools/list_changed`` on its own — callers with an
        MCP ``Context`` in hand should call ``_notify_list_changed`` to
        push the notification to connected clients.
        """
        services = await self._async_get("/v1/services")
        if services is None:
            # The bus fetch FAILED (transient network / bus error) — distinct
            # from an empty list (no agents). Returning [] here would make
            # reconciliation treat every agent as gone and wipe ALL skill tools
            # (and fire tools/list_changed) on a blip, so skip this pass instead.
            logger.warning("refresh_skills: /v1/services fetch failed; skipping reconciliation")
            return {"added": [], "removed": []}
        # Map each currently-live EXPOSED (fitted) tool name back to its
        # (agent_id, skill_name) — recovery can't parse the fitted name (the
        # tail may be truncated + hashed), so carry the source identity here.
        live: dict[str, tuple[str, str]] = {}
        for svc in services:
            if svc.get("status") != "healthy":
                continue
            agent_id = svc["id"]
            for skill_name in svc.get("skills", []):
                live[self._fit_tool_name(f"{agent_id}.{skill_name}")] = (agent_id, skill_name)

        # Reconcile only SKILL tools. Distinguish them by type — everything in
        # _registered_tools that isn't a tracked flow tool — rather than by name
        # pattern, so a dotted flow name (``evaluate_spec.v2``) isn't mistaken
        # for an ``agent_id.skill`` tool and wrongly removed
        # (fr_khonliang-bus_f01ee092). bus_* built-ins aren't in
        # _registered_tools, so they're already excluded.
        currently_registered = self._registered_tools - self._flow_tools

        added: list[str] = []
        for tool_name in sorted(set(live) - currently_registered):
            agent_id, skill_name = live[tool_name]
            if self._register_one_skill(agent_id, skill_name):
                added.append(tool_name)

        removed: list[str] = []
        for tool_name in sorted(currently_registered - set(live)):
            try:
                self.mcp.remove_tool(tool_name)
            except Exception as e:
                logger.warning("Failed to remove tool %s: %s", tool_name, e)
                continue
            self._registered_tools.discard(tool_name)
            self._skill_routes.pop(tool_name, None)
            removed.append(tool_name)

        if added or removed:
            logger.info(
                "refresh_skills: +%d -%d (added=%s removed=%s)",
                len(added), len(removed), added, removed,
            )
        return {"added": added, "removed": removed}

    async def _refresh_and_notify(self, ctx: Context | None) -> None:
        """Refresh skill tools, then push ``tools/list_changed`` if we have a ctx.

        Called by lifecycle handlers after start/stop/restart — these are
        the common triggers for a skill-set change. ``ctx`` is the MCP
        request context; without it we can't fire the notification (no
        session handle), but the refresh itself still happens.
        """
        diff = await self.refresh_skills()
        if ctx is not None and (diff["added"] or diff["removed"]):
            await self._notify_list_changed(ctx)

    async def _resync_agent(self, agent_id: str) -> dict:
        """Reconcile only ``agent_id``'s skill tools against current bus state.

        Like :meth:`refresh_skills` but scoped to a single agent — the targeted
        half of ``bus_force_resync`` (fr_khonliang-bus_20f98355). Returns
        ``{added, removed, before_count, after_count}`` (counts of THIS agent's
        skill tools), or ``{error: ...}`` if the bus fetch failed (so a transient
        blip doesn't wipe the agent's tools — same guard as refresh_skills).
        """
        services = await self._async_get("/v1/services")
        if services is None:
            return {"error": "bus fetch failed", "added": [], "removed": []}
        prefix = f"{agent_id}."
        # Map each live EXPOSED (fitted) tool name back to its skill_name — the
        # fitted name's tail may be truncated, so recovery can't parse it.
        live: dict[str, str] = {}
        for svc in services:
            if svc.get("id") != agent_id or svc.get("status") != "healthy":
                continue
            for skill_name in svc.get("skills", []):
                live[self._fit_tool_name(f"{prefix}{skill_name}")] = skill_name
        # This agent's currently-registered skill tools, by EXACT ownership from
        # _skill_routes — not a name prefix match. _fit_tool_name can truncate a
        # long agent_id past the ``agent_id.`` boundary, so a prefix filter would
        # miss those tools (codex review: leaves stale tools / phantom adds).
        current = {
            name for name, (aid, _) in self._skill_routes.items()
            if aid == agent_id
        }
        before_count = len(current)

        added: list[str] = []
        for tool_name in sorted(set(live) - current):
            if self._register_one_skill(agent_id, live[tool_name]):
                added.append(tool_name)

        removed: list[str] = []
        for tool_name in sorted(current - set(live)):
            try:
                self.mcp.remove_tool(tool_name)
            except Exception as e:
                logger.warning("force_resync: failed to remove %s: %s", tool_name, e)
                continue
            self._registered_tools.discard(tool_name)
            self._skill_routes.pop(tool_name, None)
            removed.append(tool_name)

        # Refresh tools whose NAME is unchanged but whose registry metadata
        # (description) changed since registration. Diffing live-vs-current by
        # name alone misses an agent that re-registered the same skill names
        # with a revised description — the exact external-re-registration case
        # this tool recovers from. Without this, bus_force_resync would report
        # success and fire tools/list_changed while the client keeps re-listing
        # the stale description (codex review, fr_khonliang-bus_20f98355).
        updated: list[str] = []
        unchanged = set(live) & current
        if unchanged:
            skills = await self._async_get("/v1/skills", params={"agent_id": agent_id})
            # Mirror _register_one_skill's effective description (empty falls back
            # to the synthetic label) so an unchanged description doesn't churn.
            # Key by the fitted name to match what's registered.
            want_desc: dict[str, str] = {}
            for s in (skills or []):
                tn = self._fit_tool_name(f"{prefix}{s['name']}")
                want_desc[tn] = s.get("description", "") or f"{agent_id} skill: {s['name']}"
            for tool_name in sorted(unchanged):
                want = want_desc.get(tool_name)
                if want is None:
                    continue  # not in /v1/skills payload; leave as-is
                have = self._registered_tool_description(tool_name)
                if have is None or have == want:
                    continue
                try:
                    self.mcp.remove_tool(tool_name)
                except Exception as e:
                    logger.warning("force_resync: failed to refresh %s: %s", tool_name, e)
                    continue
                # Clear BOTH the registration and the route so the re-register
                # isn't short-circuited by the same-skill no-op guard.
                self._registered_tools.discard(tool_name)
                self._skill_routes.pop(tool_name, None)
                self._register_one_skill(agent_id, live[tool_name])
                updated.append(tool_name)

        after_count = before_count + len(added) - len(removed)
        return {
            "added": added,
            "removed": removed,
            "updated": updated,
            "before_count": before_count,
            "after_count": after_count,
        }

    async def _notify_list_changed(self, ctx: Context) -> bool:
        """Fire MCP ``notifications/tools/list_changed`` to the active session.
        Returns True iff the notification was sent.

        Best-effort: some transports / clients don't support the notification,
        and the session may not expose ``send_tool_list_changed`` on all
        library versions. A failure here is not fatal to the overall
        lifecycle op; log and continue.
        """
        try:
            send = getattr(ctx.session, "send_tool_list_changed", None)
            if send is not None:
                await send()
                return True
        except Exception as e:
            logger.warning("tools/list_changed notification failed: %s", e)
        return False

    def _fit_tool_name(self, raw_name: str) -> str:
        """Return an exposed tool name guaranteed to fit the 64-char API limit.

        If ``{self._mcp_tool_prefix}{raw_name}`` is within the limit, ``raw_name``
        is returned unchanged. Otherwise the name is truncated and a short stable
        hash of the FULL raw name is appended — deterministic across restarts and
        collision-resistant, so a given skill always maps to the same exposed
        name. Only the TAIL is cut, so the ``agent_id.`` front survives and
        prefix-scoped reconcile filters stay valid.

        The budget depends on the client-facing server key (``_mcp_tool_prefix``),
        which is configurable because the bus can't observe the client's config.

        Dispatch is unaffected: ``_skill_proxy`` / ``_flow_proxy`` route on the
        captured agent_id/skill_name/flow_name, not the exposed name. But every
        reconcile path MUST fit names the same way so add/remove/update diffs
        still match what was registered.
        """
        budget = MCP_TOOL_NAME_LIMIT - len(self._mcp_tool_prefix)
        if len(raw_name) <= budget:
            return raw_name
        # 48-bit blake2s digest of the FULL raw name. 48 bits keeps collisions
        # negligible even for adversarial same-prefix names (a 24-bit suffix is
        # small enough to construct collisions that would silently drop a tool);
        # _register_one_skill also logs loudly if one ever occurs.
        digest = hashlib.blake2s(raw_name.encode(), digest_size=_FIT_HASH_BYTES).hexdigest()
        suffix = f"_{digest}"
        # __init__ guarantees budget >= _MIN_TOOL_NAME_BUDGET (> suffix len), so
        # keep is positive; max(0, …) is belt-and-suspenders against a negative
        # slice (which would trim the tail and leave an over-limit name).
        keep = max(0, budget - len(suffix))
        return (raw_name[:keep] + suffix)[:budget]

    def _registered_tool_description(self, tool_name: str) -> str | None:
        """Best-effort read of a registered tool's current description.

        Reads FastMCP's tool registry (private API) so a resync can detect a
        description change on an unchanged tool name. Returns None when the tool
        isn't registered or the registry internals aren't accessible.
        """
        try:
            tool = self.mcp._tool_manager._tools.get(tool_name)
        except Exception:
            return None
        return getattr(tool, "description", None) if tool is not None else None

    def _register_one_skill(self, agent_id: str, skill_name: str) -> bool:
        """Register one skill tool. Returns True iff it was newly registered.

        False means it was already registered (no-op) OR its fitted name
        collided with another tool — callers use this to avoid reporting a
        dropped skill as ``added`` (which would otherwise churn every refresh).
        """
        # Exposed name is capped at the 64-char API limit; dispatch below still
        # routes on the captured agent_id/skill_name, so a fitted name is
        # transparent to callers.
        tool_name = self._fit_tool_name(f"{agent_id}.{skill_name}")
        existing = self._skill_routes.get(tool_name)
        if existing == (agent_id, skill_name):
            return False  # already registered, same skill — no-op
        if existing is not None or tool_name in self._flow_tools:
            # The fitted name is already claimed by a DIFFERENT skill or by a
            # flow tool (astronomically unlikely with a 48-bit hash, but never
            # drop a tool silently — and don't let refresh_skills churn on it).
            owner = existing if existing is not None else f"flow {tool_name!r}"
            logger.error(
                "tool-name collision: %s already routes to %s; dropping skill (%s, %s)",
                tool_name, owner, agent_id, skill_name,
            )
            return False
        if tool_name in self._registered_tools:
            return False
        self._registered_tools.add(tool_name)
        # Record exact ownership so a scoped resync identifies this agent's
        # tools without parsing the (possibly truncated) exposed name.
        self._skill_routes[tool_name] = (agent_id, skill_name)

        adapter = self

        # Fetch skill description from the registry
        skills = self._get("/v1/skills", params={"agent_id": agent_id})
        description = ""
        for s in (skills or []):
            if s["name"] == skill_name:
                description = s.get("description", "")
                break

        # Dynamic tool — takes kwargs as JSON string since we don't know
        # the schema at generation time (progressive disclosure). The
        # explicit ``mcp_timeout`` kwarg is part of the schema so Claude
        # can override the default cap without prior knowledge of the
        # legacy in-args hint convention. FastMCP forbids underscore-
        # prefixed parameter names, so the schema-level kwarg drops the
        # underscore that the in-args hint still carries.
        @self.mcp.tool(name=tool_name, description=description or f"{agent_id} skill: {skill_name}")
        async def _skill_proxy(args: str = "{}", mcp_timeout: int | None = None) -> str:
            """Route to bus agent. Pass args as JSON string.

            ``mcp_timeout`` (seconds): override the adapter's default
            request timeout for this single call. Use it for skills that
            legitimately run >60s (long ingest, deep distill, slow review).
            Wins over an ``_mcp_timeout`` value embedded in ``args``.
            """
            try:
                parsed_args = json.loads(args) if isinstance(args, str) else args
            except json.JSONDecodeError:
                return f"error: invalid JSON args: {args}"
            if not isinstance(parsed_args, dict):
                return "error: args must be a JSON object"
            budget = extract_response_budget(parsed_args)
            timeout = adapter._resolve_timeout(mcp_timeout, parsed_args)

            result = await adapter._async_request(
                agent_id, skill_name, parsed_args, timeout=timeout,
            )
            if "error" in result:
                return adapter._format_error(result)
            return await adapter._format_tool_result(
                producer=agent_id,
                operation=skill_name,
                result=result.get("result", ""),
                budget=budget,
            )

        return True

    def _register_flow_tools(self) -> None:
        """Generate an @mcp.tool for each available collaborative flow."""
        flows = self._get("/v1/flows")
        for flow in (flows or {}).get("available", []):
            self._register_one_flow(flow)

    def _register_one_flow(self, flow: dict) -> None:
        flow_name = flow["name"]
        # Exposed name capped at the API limit; the proxy below routes on the
        # captured raw flow_name (flow_id), so a fitted name is transparent.
        tool_name = self._fit_tool_name(flow_name)
        if tool_name in self._registered_tools:
            # Collided with an already-registered skill or flow tool
            # (astronomically unlikely with a 48-bit hash). Log loudly,
            # symmetric to _register_one_skill, rather than silently skip.
            logger.error(
                "tool-name collision: flow %r fits to %s which is already "
                "registered; dropping flow", flow_name, tool_name,
            )
            return
        self._registered_tools.add(tool_name)
        self._flow_tools.add(tool_name)

        adapter = self
        description = flow.get("description", "") or f"Collaborative flow: {flow_name}"

        @self.mcp.tool(name=tool_name, description=description)
        async def _flow_proxy(args: str = "{}", mcp_timeout: int | None = None) -> str:
            """Execute a collaborative flow. Pass args as JSON string.

            ``mcp_timeout`` (seconds): caps the adapter→bus transport AND
            is forwarded to ``FlowRequest.timeout`` so ``FlowEngine._call_agent``
            uses it as the per-step cap rather than its built-in 30s default.
            Without that plumbing, a flow whose inner agent step takes >30s
            would be truncated inside the engine even when the outer MCP
            timeout is generous. Wins over an ``_mcp_timeout`` value
            embedded in ``args``.
            """
            try:
                parsed_args = json.loads(args) if isinstance(args, str) else args
            except json.JSONDecodeError:
                return f"error: invalid JSON args: {args}"
            if not isinstance(parsed_args, dict):
                return "error: args must be a JSON object"
            budget = extract_response_budget(parsed_args)
            timeout = adapter._resolve_timeout(mcp_timeout, parsed_args)

            flow_body: dict[str, Any] = {"flow_id": flow_name, "args": parsed_args}
            if timeout is not None:
                flow_body["timeout"] = timeout

            result = await adapter._async_post(
                "/v1/flow",
                flow_body,
                http_timeout=(timeout or adapter.default_timeout_s) + 5.0,
            )
            if "error" in result:
                return adapter._format_error(result)
            return await adapter._format_tool_result(
                producer="flow",
                operation=flow_name,
                result=result.get("result", ""),
                budget=budget,
            )

    # -- Control-plane helpers --

    def _coerce_timeout(self, raw: Any, source: str = MCP_TIMEOUT_ARG) -> float | None:
        """Validate a raw timeout value from either the top-level
        ``mcp_timeout`` kwarg or the legacy in-args ``_mcp_timeout`` hint.
        ``source`` is the spelling used in the warning logs so an operator
        can see which ingress path supplied a bad value (the two spellings
        differ because FastMCP rejects underscore-prefixed kwarg names).
        Returns None when absent or invalid (adapter default applies).

        Rejects ``nan`` and ``inf`` for parity with ``_resolve_default_timeout``:
        ``json.loads`` happily parses ``NaN``/``Infinity`` and either would
        propagate down to ``httpx.Timeout(...)`` with bad consequences
        (``inf`` effectively disables the cap; ``nan`` raises later)."""
        if raw is None:
            return None
        try:
            value = float(raw)
        except (TypeError, ValueError):
            logger.warning("Invalid %s value (not numeric): %r", source, raw)
            return None
        if not math.isfinite(value):
            logger.warning("Invalid %s value (not finite): %r", source, raw)
            return None
        if value <= 0:
            logger.warning("Invalid %s value (non-positive): %r", source, raw)
            return None
        return value

    def _pop_timeout_hint(self, args: dict) -> float | None:
        """Extract and remove the ``_mcp_timeout`` control-plane hint from
        skill args so it isn't forwarded to the skill handler. Returns None
        when absent or invalid (adapter default applies)."""
        return self._coerce_timeout(args.pop(MCP_TIMEOUT_ARG, None), MCP_TIMEOUT_ARG)

    def _resolve_timeout(
        self, top_level: int | float | None, args: dict
    ) -> float | None:
        """Pick the effective per-call timeout for a skill or flow call.

        Top-level ``mcp_timeout`` kwarg (visible in the tool's JSON schema)
        wins over the legacy ``_mcp_timeout`` hint (hidden inside the args
        JSON string). Either path strips the hint from ``args`` so the
        skill handler never sees it. Invalid values silently fall through
        to the next tier; warning logs label the bad value with the source
        spelling so it's clear which ingress was supplied."""
        # Always pop the in-args hint to keep it out of the forwarded args,
        # even when the top-level kwarg ultimately wins.
        in_args = self._pop_timeout_hint(args)
        top = self._coerce_timeout(top_level, "mcp_timeout")
        return top if top is not None else in_args

    def _format_error(self, result: dict) -> str:
        """Render a bus error dict as a non-empty MCP string. Preserves the
        ``timed_out`` marker and trace_id (when present) so callers can tell
        a transport truncation apart from a skill-level failure."""
        parts: list[str] = [f"error: {result.get('error', 'unknown error')}"]
        if result.get("timed_out"):
            parts.append("timed_out=true")
            if (timeout_s := result.get("timeout_s")) is not None:
                parts.append(f"timeout_s={timeout_s}")
        if (trace_id := result.get("trace_id")):
            parts.append(f"trace_id={trace_id}")
        return " ".join(parts)

    # -- HTTP helpers --

    def _get(self, path: str, params: dict | None = None) -> Any:
        try:
            r = self._http.get(f"{self.bus_url}{path}", params=params)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            logger.warning("Bus request failed: GET %s: %s", path, e)
            return None

    async def _async_get(self, path: str, params: dict | None = None) -> Any:
        """Async counterpart to :meth:`_get` — used from async handlers (e.g.
        refresh_skills) so the bus fetch doesn't run the sync client from inside
        the event loop (fr_khonliang-bus_f01ee092)."""
        try:
            r = await self._async_http.get(f"{self.bus_url}{path}", params=params)
            r.raise_for_status()
            return r.json()
        except asyncio.CancelledError:
            # Never swallow cancellation — let shutdown / timeout propagate.
            # (CancelledError is a BaseException, so ``except Exception`` already
            # excludes it; the explicit clause just makes the intent clear.)
            raise
        except Exception as e:
            logger.warning("Bus request failed: GET %s: %s", path, e)
            return None

    async def _async_request(
        self,
        agent_id: str,
        operation: str,
        args: dict,
        timeout: float | None = None,
    ) -> dict:
        """POST to /v1/request. Timeout applies to both httpx transport and the
        bus-side ``timeout`` field (so the server's bus→agent call doesn't cap
        before ours does). When the bus returns a JSON body, callers may
        receive bus-supplied fields such as ``trace_id``. If the httpx
        transport itself times out, this method instead returns a synthetic
        dict with ``timed_out=True`` and ``timeout_s`` but no bus response
        metadata (no ``trace_id``) — the request never reached the bus or the
        response never made it back.
        """
        resolved = float(timeout) if timeout is not None else self.default_timeout_s
        # Give the bus a small buffer to return its own timeout envelope
        # gracefully before the client-side transport gives up.
        transport_timeout = resolved + 5.0
        try:
            r = await self._async_http.post(
                f"{self.bus_url}/v1/request",
                json={
                    "agent_id": agent_id,
                    "operation": operation,
                    "args": args,
                    "timeout": resolved,
                },
                timeout=httpx.Timeout(transport_timeout),
            )
            return r.json()
        except httpx.TimeoutException as e:
            logger.warning(
                "MCP transport timeout after %.1fs for %s.%s: %s",
                transport_timeout, agent_id, operation, e,
            )
            return {
                "error": f"mcp transport timeout after {transport_timeout:.1f}s",
                "timed_out": True,
                "timeout_s": resolved,
            }
        except asyncio.CancelledError:
            raise
        except Exception as e:
            return {"error": str(e)}

    async def _lifecycle_post(self, agent_id: str, op: str) -> dict:
        """POST /v1/install/{id}/{op} with the bus token (if any)."""
        return await self._async_post(
            f"/v1/install/{agent_id}/{op}", {}, headers=self._lifecycle_headers
        )

    async def _async_post(
        self,
        path: str,
        body: dict,
        http_timeout: float | None = None,
        headers: dict[str, str] | None = None,
    ) -> dict:
        try:
            kwargs: dict = {"json": body}
            if http_timeout is not None:
                kwargs["timeout"] = httpx.Timeout(http_timeout)
            if headers:
                kwargs["headers"] = headers
            r = await self._async_http.post(f"{self.bus_url}{path}", **kwargs)
            return r.json()
        except httpx.TimeoutException as e:
            effective = http_timeout if http_timeout is not None else self.default_timeout_s
            logger.warning(
                "MCP transport timeout after %.1fs for POST %s: %s",
                effective, path, e,
            )
            return {
                "error": f"mcp transport timeout after {effective:.1f}s",
                "timed_out": True,
                "timeout_s": effective,
            }
        except asyncio.CancelledError:
            raise
        except Exception as e:
            return {"error": str(e)}

    async def _format_tool_result(
        self,
        *,
        producer: str,
        operation: str,
        result: Any,
        budget,
    ) -> str:
        """Return a bounded envelope for dynamic skill and flow outputs."""
        text, content_type = serialize_result(result)
        artifact = None
        if len(text) > budget.max_chars:
            artifact = await self._async_post(
                "/v1/artifacts",
                {
                    "kind": "tool_result",
                    "title": f"{producer}.{operation} result",
                    "content": text,
                    "producer": producer,
                    "content_type": content_type,
                    "metadata": {
                        "operation": operation,
                        "mcp_tool": f"{producer}.{operation}",
                    },
                },
            )
            if artifact and "error" in artifact:
                logger.warning(
                    "Failed to store artifact for %s.%s: %s",
                    producer,
                    operation,
                    artifact["error"],
                )
                artifact = None

        envelope = build_response_envelope(
            ok=True,
            status="ok",
            producer=producer,
            operation=operation,
            text=text,
            budget=budget,
            artifact=artifact,
            content_type=content_type,
            value=result,  # keep structured results structured (no line-fragmenting)
        )
        return dumps_envelope(envelope)


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------


def _resolve_default_timeout(cli_value: float | None) -> float:
    """Resolve the adapter-level default timeout from CLI / env / library.

    Precedence: explicit ``--default-timeout`` CLI arg, then
    ``KHONLIANG_MCP_DEFAULT_TIMEOUT`` env var, then ``DEFAULT_MCP_TIMEOUT_S``.
    Invalid env values log a warning and fall back to the library default.
    An invalid CLI value (non-positive or non-finite) raises ``ValueError``
    — the CLI is an explicit operator choice, so we fail loudly rather than
    silently falling back the way env does.
    """
    if cli_value is not None:
        value = float(cli_value)
        if not math.isfinite(value) or value <= 0:
            raise ValueError(
                f"--default-timeout must be a positive finite number, got {cli_value!r}"
            )
        return value
    env = os.environ.get("KHONLIANG_MCP_DEFAULT_TIMEOUT")
    if env:
        try:
            value = float(env)
            if math.isfinite(value) and value > 0:
                return value
            logger.warning(
                "KHONLIANG_MCP_DEFAULT_TIMEOUT must be a positive finite "
                "number, got %r — using default",
                env,
            )
        except ValueError:
            logger.warning(
                "KHONLIANG_MCP_DEFAULT_TIMEOUT not numeric (%r) — using default",
                env,
            )
    return DEFAULT_MCP_TIMEOUT_S


_TAILSCALE_IPV4 = ipaddress.ip_network("100.64.0.0/10")


def _is_local_bus(addr: str) -> bool:
    """Whether ``addr`` is this host's bus (UDS or a loopback TCP host)."""
    if addr.startswith("unix://"):
        return True
    host = urlparse(addr).hostname or ""
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def main():
    parser = argparse.ArgumentParser(description="khonliang-bus MCP adapter")
    parser.add_argument(
        "--bus",
        default=None,
        help=(
            "Bus address (http://host:port or unix://<sock>). Optional — when "
            "omitted, resolved via discover_bus(): KHONLIANG_BUS_URL env, then "
            "~/.khonliang/bus.sock, then http://localhost:8787."
        ),
    )
    parser.add_argument(
        "--default-timeout",
        type=float,
        default=None,
        help=(
            "Adapter-level default timeout (seconds). For skill calls, "
            "applies symmetrically to the adapter→bus transport AND the "
            "bus's per-request timeout field. For flow calls, applies "
            "only to the +5s-buffered transport cap; "
            "``FlowRequest.timeout`` is omitted when no per-call "
            "override is supplied, and in that omitted case the engine "
            "falls back to its built-in per-step cap (the adapter "
            "default does NOT propagate to per-step). Overrides "
            "KHONLIANG_MCP_DEFAULT_TIMEOUT env var. A per-call override "
            "is symmetric on both surfaces: the top-level "
            "``mcp_timeout`` kwarg on a skill or flow tool, or the legacy "
            "``_mcp_timeout`` hint embedded in the ``args`` JSON string."
        ),
    )
    parser.add_argument(
        "--mcp-server-key",
        default=None,
        help=(
            "Client-facing MCP server key — the ``.mcp.json`` / codex "
            "``[mcp_servers.<key>]`` name under which this server is "
            "registered. Determines the ``mcp__<key>__`` tool-name prefix "
            "and thus the 64-char budget used to cap long tool names. "
            "Defaults to KHONLIANG_MCP_SERVER_KEY env, then "
            f"'{DEFAULT_MCP_SERVER_KEY}'. Set it to match your config if you "
            "register the server under a different (especially longer) key."
        ),
    )
    parser.add_argument(
        "--token-file",
        default=None,
        help=(
            "Bus control token file; used only for bus_start_agent / "
            f"bus_stop_agent / bus_restart_agent. Default: env {TOKEN_FILE_ENV}, "
            f"then {TOKEN_ENV}, then ~/.khonliang/bus.token if present and the bus is local "
            "(unix:// or a loopback host)."
        ),
    )
    parser.add_argument(
        "--origin-token-file",
        help="MCP origin bearer file (env: KHONLIANG_BUS_ORIGIN_TOKEN_FILE); use HTTPS when available",
    )
    parser.add_argument("--allow-insecure-tailnet", action="store_true",
                        help="Allow plain HTTP with credentials to any host; use only for a trusted tailnet host")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
        stream=sys.stderr,
    )

    try:
        default_timeout = _resolve_default_timeout(args.default_timeout)
    except ValueError as exc:
        parser.error(str(exc))
    bus_addr = discover_bus(args.bus)
    bus_token = None
    if args.token_file:
        logger.warning("--token-file is deprecated for MCP; use --origin-token-file for bus access")
    try:
        if args.token_file or _is_local_bus(bus_addr):
            bus_token = read_client_token(args.token_file)
        adapter = BusMCPAdapter(
            bus_addr,
            default_timeout_s=default_timeout,
            mcp_server_key=args.mcp_server_key,
            bus_token=bus_token,
            origin_token_file=args.origin_token_file,
            allow_insecure_tailnet=args.allow_insecure_tailnet,
        )
    except (OSError, RuntimeError, ValueError) as exc:
        parser.error(f"cannot configure bus credentials: {exc}")
    mcp = adapter.build()

    # Count the tools actually registered on the server rather than a
    # hardcoded built-in offset, which silently drifts whenever a built-in
    # tool is added or removed. At startup no agent skills are registered
    # yet, so this reflects the built-in surface and stays correct as it grows.
    tool_count = len(asyncio.run(mcp.list_tools()))
    logger.info(
        "Bus-MCP adapter started. %d tools registered. Bus: %s Default timeout: %.1fs",
        tool_count,
        bus_addr,
        default_timeout,
    )

    try:
        mcp.run(transport="stdio")
    finally:
        # Best-effort: release the adapter's httpx connection pools on exit.
        # ``mcp.run`` is blocking/sync, so the event loop is free here. Suppress
        # errors — process exit reclaims the sockets regardless
        # (fr_khonliang-bus_f6da19a7).
        try:
            asyncio.run(adapter.aclose())
        except Exception:
            logger.debug("adapter aclose on shutdown failed", exc_info=True)


if __name__ == "__main__":
    main()
