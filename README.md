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
through `store-primary.*`. `bus_artifact_distill[_many]` remain compatibility
aliases and forward to Store when the Store backend is enabled.

Use artifacts instead of inlining raw pytest output, full command stdout/stderr,
large diffs, large FR lists, or full file contents.

### Artifact backend

`artifacts.backend: bus` (default) keeps the legacy Bus artifact database.
After importing historical artifacts with their original IDs, switch to
`artifacts.backend: store` in the `create_app` config mapping (see
[`config.example.yaml`](config.example.yaml)). For the CLI use
`--artifact-backend store` or `KHONLIANG_BUS_ARTIFACT_BACKEND=store`. Enable
this only with a reachable `store-primary` running the artifact authority
skills, the matching MCP adapter release, and `khonliang-bus-lib` with
`khonliang_bus.store_client` (bus-lib PR #26).

Store mode writes MCP overflow and async results only to Store; legacy
artifact HTTP reads, writes, and distillation also forward to Store. The
legacy write fence still prevents local writes and does not block Store.
There is no legacy database fallback. On a Store outage, MCP overflow
returns a truncated inline preview marked `store_unavailable` or, for
very small budgets, a compact typed error with no artifact ID.

Store-backed async requests reserve an artifact before returning `accepted`.
Poll `GET /v1/request/{artifact_id}` for IDs and delivery status only:
`accepted` is pending, `ok` or `failed` means the result (including agent
errors) was committed, and `result_delivery_failed` includes a typed
`error_code` such as `store_unavailable`. A failed reservation is returned
directly by `POST /v1/request` and the target skill is not dispatched.

### Operator-only Store migration

Start this Bus release against the source database once before exporting; that
initializes the artifact mutation journal. Run the exporter locally with
filesystem access to the database and its WAL files. The export is read-only
and contains the **full artifact bodies**, not the bounded HTTP views. Keep
both the database and exports private.

```bash
python -m bus.artifact_export --db data/bus.db --out /private/migration/baseline
python -m bus.artifact_export --db data/bus.db --out /private/migration/delta \
  --since-watermark '<baseline manifest watermark>'
```

Run the delta command only after fencing writes. Stop artifact producers and
drain outstanding async requests, then restart Bus with `--artifact-write-fence`
(app config `artifacts: {write_fence: true}`). Alternatively, on a trusted
listener set `KHONLIANG_BUS_ARTIFACT_ADMIN_TOKEN` at startup and send
`POST /v1/admin/artifacts/write-fence` with `Authorization: Bearer <token>`.
That route is disabled without a token and refuses with HTTP 409 if async
requests are still pending. It waits for active artifact inserts to finish
before acknowledging. The HTTP fence lasts until restart; keep the startup
flag configured to stay fenced across restarts. Use only one Bus process
against the source DB and don't modify it directly. New artifact writes
(including distillation misses and new async requests) return HTTP 503 with
`error.code: artifact_writes_fenced`; reads and existing cache hits still work.

Each invocation uses one SQLite read snapshot, writes batches of up to 100
JSONL rows, and only publishes its output directory when all selected rows
verify. The destination must be new or empty, with an existing parent. Each
row contains Store import fields, including Base64 of the original payload,
size and SHA-256; legacy trace and content type are preserved. Additional
SQLite columns, if any, go into `extra` (`{"$sqlite_blob_b64":"..."}` encodes a
SQLite BLOB there). `manifest.json` lists batch row counts, byte totals for the
decoded bodies, and SHA-256 of each JSONL file as written.

`--limit N` caps the invocation; if `has_more` is true, resume into a new
directory with `--after-id` set to the manifest's `high_water_id` (last emitted
ID), keeping `--since-watermark` unchanged for a resumed delta. Store import
should verify the batch digest and treat only identical rows as safe replays.
Each invocation opens a new snapshot. If resuming a live baseline, keep the
**first** baseline's `watermark` for the final delta: rows inserted behind
the ID cursor will then be included, and any overlap is a safe replay if
identical.

The watermark is separate from the ID cursor. It tracks SQLite `rowid`
plus the mutation-journal position and snapshot row count. Bus never
updates or deletes artifact rows in production; even an expired
distillation produces a new row and cache hits don't refresh TTL.
`rowid` catches new inserts regardless of ID order, timestamp ties or clock
skew. Post-baseline updates, replacements and deletions are logged
transactionally and cause the delta to fail rather than skip changed rows.
Use the same database throughout; do not run `VACUUM`, rebuild the table,
clear the journal, or swap in a restored database between snapshots.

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
