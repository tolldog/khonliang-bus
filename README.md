# khonliang-bus

Python agent orchestration platform for the khonliang ecosystem.

The bus is the single MCP surface Claude connects to. Agents register skills
with the bus, the MCP adapter exposes those skills as tools, and requests are
routed through the bus instead of loading every project MCP directly.

## What It Provides

- **Single MCP adapter** for Claude-facing tools.
- **Agent lifecycle**: install, start, stop, restart, heartbeat, and service
  registry.
- **Request/reply routing** to registered agent callback URLs.
- **Pub/sub and long-poll waits** for cross-agent events.
- **Collaborative flows** built from registered agent skills.
- **Sessions** for long-running agent work.
- **Artifacts** for large outputs, logs, diffs, test output, and distilled
  context.
- **Response envelopes** that keep MCP responses bounded by default.
- **GitHub webhook ingestion** for repository events.

## Quick Start

Install the package in the active environment:

```bash
python -m pip install -e ".[mcp]"
```

Run the bus HTTP service:

```bash
python -m bus --port 8788 --db /tmp/khonliang-bus.db
```

Run the MCP adapter against that bus:

```bash
python -m bus.mcp_adapter --bus http://localhost:8788
```

Example local `.mcp.json` entry:

```json
{
  "mcpServers": {
    "khonliang-bus": {
      "command": "python",
      "args": ["-m", "bus.mcp_adapter", "--bus", "http://localhost:8788"]
    }
  }
}
```

Keep `.mcp.json` local and git-ignored. It contains machine-specific command
paths and live service URLs.

## Configuration And Local State

The bus does not require a checked-in config file. Runtime configuration is
provided by command-line flags and local MCP client settings:

- `python -m bus --port ... --host ... --db ...`
- `python -m bus.mcp_adapter --bus ...`
- local `.mcp.json` entries for Claude/Codex clients

Keep these local-only:

- `.mcp.json`
- SQLite bus databases
- agent working directories
- process logs
- machine-specific command paths

Shared contracts and defaults should be documented in this repo or
`khonliang-bus-lib`, not encoded in local config files.

## Current Architecture

```text
Claude
  |
  | stdio MCP
  v
bus.mcp_adapter
  |
  | HTTP request/reply
  v
khonliang-bus FastAPI service
  |
  +-- service registry and lifecycle
  +-- pub/sub and wait_for_event
  +-- sessions and artifacts
  +-- flow orchestration
  |
  +-- developer agent skills
  +-- researcher agent skills
  +-- domain agents
```

The old Go bus implementation has been retired. The current bus is the Python
service in `bus/`, with shared agent clients supplied by `khonliang-bus-lib`.

## Agent Lifecycle

The bus owns installed agent process lifecycle. Agents register with a callback
URL, heartbeat, and advertise their skills/collaborations.

Common MCP tools:

- `bus_services` lists registered agents and health.
- `bus_status` summarizes registered/installed agents, skills, and flows.
- `bus_start_agent(agent_id)` starts an installed agent.
- `bus_stop_agent(agent_id)` stops an installed agent.
- `bus_restart_agent(agent_id)` restarts an installed agent.
- `bus_refresh_skills()` refreshes MCP tools after agent skill changes.

Skill tools are generated dynamically from agent registrations. Tool names are
namespaced by agent id, for example `developer-primary_next_work_unit`.

### Lifecycle route authentication

`POST /v1/install`, `DELETE /v1/install/{id}` and
`POST /v1/install/{id}/{start,stop,restart}` set and run the command the bus
launches as its own user, so they require `Authorization: Bearer <token>` on
every listener (TCP and UDS). Without it they return `401`. `GET /v1/install`
and all other routes are unchanged.

The token lives in a file readable only by the bus's service user:

1. `python -m bus --token-file <path>`, else
2. `KHONLIANG_BUS_TOKEN_FILE`, else
3. `~/.khonliang/bus.token` (next to `bus.sock`).

On first start the bus creates the file with mode `0600` and a random token.
It refuses to start if the file is a symlink or other non-regular file, empty,
not a single printable-ASCII token, owned by another user, or readable by
group/other. Its parent directories must be writable only by the service user
or root. To rotate, replace the file (mode `0600`), update any copies, and
restart the bus and every client that holds the token (MCP adapters read it
once at startup).

Clients that may manage agents read the same file, with the same resolution
order, and send the header. Run them as the service user (or give them a
`0600` copy through `KHONLIANG_BUS_TOKEN_FILE`):

- `python -m bus.mcp_adapter --token-file <path>` (or the env var). The
  default path is used only when the bus is local (`unix://` or a loopback
  host). The adapter sends the token on the lifecycle requests only. Without
  a token it starts normally and `bus_start_agent` / `bus_stop_agent` /
  `bus_restart_agent` return the bus's 401 message.
- `khonliang-deploy` (install, start, restart) and bus-lib `BaseAgent`
  `install` / `uninstall` get `401` until their counterpart changes send the
  header. Upgrade order: ship those clients first (an extra header is ignored
  by an older bus), then this bus.

The token is a bearer secret sent in clear over plain HTTP. Keep remote TCP
access on a private, encrypted network.

## Artifacts

Artifacts are the context firewall for large outputs. Agents should store raw
logs, command output, diffs, file bodies, research extracts, and long summaries
as artifacts, then return compact refs through MCP.

Useful artifact tools:

- `store-primary.artifact_list`
- `store-primary.artifact_metadata`
- `store-primary.artifact_head`
- `store-primary.artifact_tail`
- `store-primary.artifact_grep`
- `store-primary.artifact_excerpt`
- `store-primary.artifact_get`
- `bus_artifact_distill`
- `bus_artifact_distill_many`

The seven read tools live on the `khonliang-store` agent
(see [tolldog/khonliang-store](https://github.com/tolldog/khonliang-store)).
The bus's `/v1/artifacts/*` HTTP routes still serve the same data
as a fallback for the store agent's composite backend, but the
`bus_artifact_*` MCP tools that fronted them were retired in
khonliang-store Phase 4c — operators reach the canonical surface
through `store-primary.*`. `bus_artifact_distill[_many]` remain
on the bus until store grows an equivalent (Phase 5 territory).

Use artifacts instead of inlining raw pytest output, full command stdout/stderr,
large diffs, large FR lists, or full file contents.

## MCP Response Budgets

The MCP adapter wraps agent responses in bounded envelopes by default. Envelope
fields include:

- `ok` / `status`
- `summary`
- `findings`
- `refs` and `artifact_ids`
- `suggested_next_actions`
- `truncated` / `omitted`
- `metrics.raw_bytes`, `metrics.raw_chars`, and `metrics.inline_budget_chars`

Default inline budget is 8,000 characters. Non-high-detail calls are capped at
16,000 characters even if a caller requests more with `_response_budget_chars`.
Callers can pass `_allow_high_detail: true` for explicit inspection, but large
outputs should still be retrieved through artifact helpers.

Agent authors should treat `detail` like this:

- `compact`: one-line status, counts, and artifact refs.
- `brief`: actionable summary, top findings, and artifact refs.
- `full`: richer summary, still no raw logs, full diffs, file bodies, or context
  dumps inline.

## Feedback

Agents can report structured feedback when a workflow reveals a missing
capability, costly friction, or improvement opportunity.

Feedback kinds:

- `gap`: expected capability is missing or insufficient.
- `friction`: operation succeeded but was costly or awkward.
- `suggestion`: improvement opportunity not tied to a failing operation.

HTTP agents can `POST /v1/feedback`. WebSocket agents can send
`{"type": "feedback", "kind": "...", ...}`. Reports are queryable with
`GET /v1/feedback` or the `bus_feedback` MCP tool.

## Development

Install development/test dependencies:

```bash
python -m pip install -e ".[test,dev,mcp]"
```

Run tests:

```bash
python -m pytest
```

Run a focused test file:

```bash
python -m pytest tests/test_mcp_adapter.py -q
```

Build the package:

```bash
python -m build
```

## Status

The current bus is the Python orchestration service. Retired Go-era artifacts
have been removed from the active tree.

Implemented:

- HTTP + WebSocket service
- SQLite-backed state
- Service registry and heartbeat
- Agent lifecycle management
- Request/reply routing
- Pub/sub and long-poll waits
- Session management
- Artifact storage and distilled retrieval
- Flow orchestration
- MCP adapter with dynamic skill tools
- Response-envelope budgeting
- GitHub webhook event ingestion

Planned:

- Richer artifact indexing
- More automatic skill routing
- Researcher-librarian taxonomy/index maintenance
- Additional external protocol adapters where useful
