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

### Bus edge and laptop MCP

- `edge.routes.mode` (`--edge-routes-mode`, `KHONLIANG_BUS_EDGE_ROUTES_MODE`)
  defaults to `warn`. Watch `edge_route_denial` for the route template and
  principal kind, rate-limited to one line per route and kind per minute.
  In `enforce`, send an origin bearer on normal HTTP calls,
  including `GET /v1/health`, framework docs, and discovery. `GET /` is the
  only public endpoint (empty `204`, not a health check). Agent WebSocket
  registration and subscription keep their existing identity checks.
- **Before upgrading an existing remote listener:** TCP now defaults to
  `127.0.0.1`. Preserve the already firewalled dual-access deployment by
  explicitly setting `KHONLIANG_BUS_LISTEN=0.0.0.0:8788` for main and
  `KHONLIANG_BUS_LISTEN=0.0.0.0:8789` for dev before restarting either
  service. Keep the existing loopback/Tailscale firewall guard in place.
  For another reviewed binding, set `edge.listen` (`--edge-listen HOST:PORT`
  or `KHONLIANG_BUS_LISTEN`) or `--host`/`--port`.
- `edge.toll_devices` (`KHONLIANG_BUS_TOLL_DEVICE_VERIFIERS`) takes a JSON
  object mapping a device name to a lowercase SHA-256 hex verifier of its
  random bearer, without the file's trailing newline. Give each enrolled
  laptop a separate high-entropy bearer in a mode `0600` file. Do not give it
  an install, control, or operator token. Removing the verifier and restarting
  the bus revokes that device's bearer.
- `traces.payload_capture` defaults to `false`
  (`--trace-payload-capture`, `KHONLIANG_BUS_TRACE_PAYLOAD_CAPTURE`). New
  trace steps and dead letters keep metadata but no raw args or error body.
  Push-back cannot automatically replay a step without recorded args. This
  does not scrub existing records.
- `async_results.payload_capture` (`KHONLIANG_BUS_ASYNC_RESULT_PAYLOAD_CAPTURE`)
  is separate and defaults to `true`: async callers fetch the result or error
  body from the returned artifact ID. Set it to `false` only if callers can
  work with status/metadata alone. It does not affect unrelated artifacts.

Until the private Tailscale HTTPS front exists, the adapter automatically
allows credentialed HTTP to `100.64.0.0/10` because the existing remote bus
listener is reachable only over the guarded tailnet. The address range alone
does not establish trust. The `--allow-insecure-tailnet` flag permits plain
HTTP with credentials to **any host**; use it only temporarily for a known
tailnet host. In warn mode the adapter can still start without a token if
none is configured. Once enforced, front only the bus with private
Tailscale HTTPS, not the Dispatcher HTTP API or any Store or Genealogy
viewer. On the laptop, invoke the MCP adapter as:

```sh
python -m bus.mcp_adapter --bus https://<bus-tailnet-name> \
  --origin-token-file ~/.khonliang/mcp-origin.token
```

Roll out in `warn` first, behind the existing host perimeter, after
provisioning local client origin credentials. Confirm authenticated health
and rehearse agent reconnect, approvals, dispatcher batches, and
Store/Genealogy flows. Keep existing WS enforcement on. Promote the HTTP/WS
edge only after the Gateway and Developer caller updates (P0 rows 0.7 and
0.9) are deployed and the warn logs are clear. See
[webhook management](docs/webhook-management.md) for the separate signed
intake requirements.

Webhook replay receipts expire after seven days to bound storage. Within
that window, enforce rejects a duplicate body even if it is re-signed.
After expiry, a fresh valid envelope can deliver the same body again; an
expired envelope is still rejected by the separate five-minute signature
window.

### Lifecycle route authentication

`POST /v1/install`, `DELETE /v1/install/{id}` and
`POST /v1/install/{id}/{start,stop,restart}` require
`Authorization: Bearer <token>` on every listener (TCP and UDS). Requests
without an authorized credential return `401`. In enforce mode,
`GET /v1/install` accepts either an ordinary origin bearer or the full
lifecycle bearer (for existing deploy readiness checks).
Lifecycle credentials are separate from request-origin credentials.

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

Deploy and agent installers use the full token. Clients also accept
`KHONLIANG_BUS_TOKEN` (the value), after a configured path and before the
default file. The default is only for a local bus (UDS or loopback).
Prefer files over token values in the environment.

A host-local operator MCP process can start, stop and restart installed
agents using the separate control token, but cannot install, replace or
uninstall commands with that credential. `--token-file` remains available
with a deprecation warning for legacy MCP control clients. Do not provision
laptop MCP with lifecycle credentials for the new setup.
Configure the bus with `--control-token-file <path>` or
`KHONLIANG_BUS_CONTROL_TOKEN_FILE` to enable a distinct control token. The bus
creates and validates that file like the full token.
For example, with the `khonliang` service user whose home is `/opt/khonliang`:

1. Keep the full token at `/opt/khonliang/.khonliang/bus.token`. In the bus
   service's systemd drop-in set
   `Environment=KHONLIANG_BUS_CONTROL_TOKEN_FILE=/opt/khonliang/.khonliang/bus-control.token`
   under `[Service]`. The bus can generate both files on first start
   (`khonliang`-owned, `0600`). Keep the parent directories writable only by
   `khonliang` or root.
2. Using root, copy only the control token for the SSH-launched `ttoll` MCP
   process: `sudo install -d -o ttoll -m 0700 /home/ttoll/.khonliang` and
   `sudo install -o ttoll -m 0400 /opt/khonliang/.khonliang/bus-control.token /home/ttoll/.khonliang/bus-control.token`.
3. Run `python -m bus.mcp_adapter --token-file /home/ttoll/.khonliang/bus-control.token`
   under `ttoll` on the bus host. Without a token the adapter starts normally,
   but its lifecycle tools return `401`. Do not give the adapter the full
   token or add `omp` to any credential access list.

Ship the deploy tool first, then bus-lib to every agent venv, then this bus
with its token files configured. Older buses ignore the extra header.
Afterward verify deploy install/restart on a designated test agent.

The token is a bearer secret sent in clear over plain HTTP. Keep remote TCP
access on a private, encrypted network.

### Agent connection authentication

Agents send their own bearer token in the `Authorization` header when
connecting to `/v1/agent` or `/v1/subscribe`. The token must match the
registration or subscriber ID; subscription topics are shared. The bus injects
`KHONLIANG_BUS_ORIGIN_TOKEN` into the agents it starts, and bus-lib forwards it
on both initial connection and reconnect. HTTP registration, heartbeat, and
deregistration also require the matching agent token.

Keep `--ws-auth warn` during rollout (the default). A connection without a
credential cannot displace a live socket or a healthy HTTP registration, and
an authenticated owner can reclaim its ID. Legacy sockets are excluded from
type routing and collaborations and never receive trusted-origin delivery.
They can still claim an ID while its owner is offline, read the arguments of
requests addressed directly to it, and supply replies. Pub/sub topics are
shared; do not publish private content to them.

Update bus-lib in every agent's virtual environment, restart the agents, then
update the bus. Agents can survive a bus restart and keep running the old
bus-lib until they are restarted. Monitor `ws_unauthenticated_register` for
agents that still need credentials, then switch to `--ws-auth enforce` or
`KHONLIANG_BUS_WS_AUTH=enforce`. Embedded deployments use the `ws_auth` setting.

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
