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
- **Store-backed artifact references** for large outputs and async results.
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
  +-- sessions and async request status
  +-- flow orchestration
  |
  +-- developer agent skills
  +-- researcher agent skills
  +-- Store agent skills (artifact persistence and retrieval)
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
- `store-primary.artifact_distill`
- `store-primary.artifact_distill_many`

All artifact persistence and retrieval live on the
[`khonliang-store`](https://github.com/tolldog/khonliang-store) agent. Bus
routes these skills and does not store artifact bodies. Install a current
`khonliang-bus-lib` with `khonliang_bus.store_client` for Bus and its MCP adapter.

Use artifacts instead of inlining raw pytest output, full command stdout/stderr,
large diffs, large FR lists, or full file contents.

### Overflow and async delivery

MCP overflow writes directly to `store-primary`. On a Store outage, it
returns a truncated inline preview marked `store_unavailable` or, for
very small budgets, a compact typed error with no artifact ID.

Async requests reserve a Store artifact before returning `accepted`.
Poll `GET /v1/request/{artifact_id}` for IDs and delivery status only:
`accepted` is pending, `ok` or `failed` means the result (including agent
errors) was committed, and `result_delivery_failed` includes a typed
`error_code` such as `store_unavailable`. A failed reservation is returned
directly by `POST /v1/request` and the target skill is not dispatched.

### Upgrading an existing Bus database

Before deploying this release, complete the Store cutover on the prior
Store-forwarding release. Verify that historical IDs resolve in Store,
that producers and readers no longer call the legacy routes, and that
overflow and async results work through Store. Finish the rollback
observation period and take a pre-cleanup backup of `bus.db`.

If legacy artifact tables remain, Bus refuses to start unless
`artifacts.legacy_table_dropped_ok: true` is set in the `create_app` config
mapping (see [`config.example.yaml`](config.example.yaml)). For the CLI
use `--legacy-table-dropped-ok`. This explicitly authorizes dropping the
tables, their indexes, and their audit triggers; it does not import data.
Fresh or already migrated databases do not need the flag. Roll back
through the previous Store-forwarding release against Store, not by
reactivating the backed-up artifact tables.

## MCP Response Budgets

Dynamic MCP skill and flow replies contain either one inline `content` value
or, for overflow, an `omitted` marker and a `refs` entry with the stored
artifact ID. Retrieve the artifact in pages with `store-primary.artifact_get`.
Unconfirmed writes return a typed error and may include a short, explicitly
truncated text excerpt; they never advertise an artifact.

`_response_budget_chars` limits the complete model-facing JSON text, including
envelope fields, references, errors, and JSON escaping. The JSON is ASCII so
its character and byte counts agree. The default is 8,000, capped at 16,000
unless `_allow_high_detail` is the JSON boolean `true` (cap: 64,000).
If neither inline content nor a reference can fit, the reply is
`{"error":"budget"}`. A limit below the 18-byte error frame is rejected before
dispatch, with that same fixed error and no caller data.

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
- Store-backed overflow and async results
- Flow orchestration
- MCP adapter with dynamic skill tools
- Response-envelope budgeting
- GitHub webhook event ingestion

Planned:

- More automatic skill routing
- Researcher-librarian taxonomy/index maintenance
- Additional external protocol adapters where useful
