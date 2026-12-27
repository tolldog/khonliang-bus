# Proposal: approval gateway for prod actions, with secret-output filtering

Status: **design proposal, not implemented.** FR: `fr_khonliang-bus_59d80d86`.
Inspiration: Nanse's connector approvals, folder scoping, blocked secret files
and rejected destructive commands (researcher entries `85f7e882c3077bb9`,
`f17d4b6fcde9c8d6`).

Paths are placeholders (`<fleet-root>`, `<prod-env-dir>`,
`<gateway-state-dir>`) and get pinned in the Phase 1 config. This design did
not read any prod file, journal or secret.

## 1. Problem

Agents change prod directly: config edits through ad-hoc scripts, service
restarts, `khonliang-deploy` runs, `sudo` file moves. Nothing records who
proposed a change, who allowed it, or what it did. Output from prod hosts goes
back to agents unfiltered: on 2026-12-22 an agent read the journal with
`journalctl`, the output contained the TabbyAPI API and admin keys (TabbyAPI
logs them at startup), and the keys had to be rotated.

Goals:

1. Every **agent-initiated** prod action is a **proposal**: a typed operation
   (structured params or a diff) plus a reason. Policy decides whether it is
   auto-approved, needs a human, or is rejected. Only the gateway executes it,
   and the gateway records the result. Operator-only changes (§3) go through a
   separate operator path. They are recorded with
   `khonliang-gateway record-operator-change`, which only approver uids can
   run, and which appends to the same audit log.
2. Everything the gateway returns passes one egress filter, and reads of
   secret files are impossible through it. Phase 4 closes or filters the other
   routes that expose the same records (§10).
3. An **audit log** records proposals, decisions, approvers and outcomes.

Non-goals: replacing `khonliang-deploy` or the bus supervisor (the gateway
calls them); a general-purpose sandbox for all agent activity (§13 isolates
canned checks only); a free-form "run this command as root" path.

Acceptance (from the FR): a config edit proposed by an agent is applied only
after approval and is logged; reading the TabbyAPI journal through the gateway
shows the keys redacted. Acceptance counts **only after Phase 4 enforcement**
(§10). Before that, the gateway is a preferred, recorded path that agents can
still route around.

## 2. Architecture overview

```
agent (omp uid / khonliang uid)
   │  khonliang-gateway client (CLI or MCP stdio server run as the agent's own uid)
   ▼  UDS <gateway-state-dir>/gateway.sock, SO_PEERCRED = real proposer uid
khonliang-gateway  (own process, user khonliang-gw)
   ├─ request schema + policy engine
   ├─ approval broker ──► Mattermost (direct, §5) / omp-worker (notification only)
   ├─ executor ──UDS──► khonliang-gw-broker (root; fixed job catalog, one-shot requests)
   ├─ egress filter (blocked sources + redaction + size caps)
   └─ audit client ──UDS──► khonliang-audit (append-only writer, own user)
```

Decisions:

- **Not inside the bus, and not proxied by it.** The bus binds `0.0.0.0` with
  no auth (see `--provenance-disclose-full` in `bus/__main__.py`), and TCP and
  UDS serve the same app. If the bus proxied proposals, `SO_PEERCRED` would
  show the bus process, not the proposer. Agents talk to the gateway socket
  directly through a client that runs as their own uid, so the peer uid is the
  real principal. The bus only receives **non-sensitive** state events
  (`proposal_id`, `kind`, `state`) on topic `gateway.events`, for waiting and
  dashboards.
- **Principal = Unix uid.** All fleet agents share `khonliang`, so per-agent
  attribution inside that uid is a label only (open question 9).
- **The gateway user holds no broad privilege.** It can run a fixed set of
  root-owned helper jobs through the broker (§6.2), write the agent-editable
  config files, and read allowlisted log sources. It cannot modify its own
  policy, the helpers, unit files or the audit store.
- **The bus supervisor gets its own uid** (`khonliang-bus`) with a private DB
  in Phase 4. Agents keep running as `khonliang`, so they cannot write launch
  specs or the bus DB.

## 3. Action kinds and request schema

Every request has the same envelope. Unknown fields are rejected.

```json
{
  "kind": "config_edit",
  "mode": "apply",
  "params": {
    "file": "bus_yaml",
    "base_sha256": "…",
    "ops": [{"set": "lazy_launch_timeout_s", "value": 60}]
  },
  "reason": "Raise lazy_launch_timeout_s to 60; cold reviewer launches time out (bug_…).",
  "refs": ["fr_khonliang-bus_59d80d86"],
  "idempotency_key": "cfg-lazy-timeout"
}
```

`refs` entries must be tracker ids (`fr_…`, `bug_…`, `dogfood_…`,
`milestone_…`) or PR URLs on registered repos. Anything else is rejected.

`mode` is `apply`, `dry_run`, or `read`. Each kind declares which modes it
supports, and anything else is rejected at submit. `dry_run` dispatches to a
separate handler that cannot mutate anything. It is not a flag passed to the
mutating handler.

Config edits are **typed field operations** (`set` / `unset` on allowlisted
key paths), not raw diffs. The client may let an agent write a diff, but it
compiles the diff to `ops` before submitting. Comments, context lines and
other free text never enter the executable record. The approver sees the ops
plus the rendered before/after diff that the gateway computes from the base.

| kind | modes | params | executes |
|---|---|---|---|
| `read` | `read` | `source` (a **named** source from the policy, e.g. `journal:tabbyapi`, `journal:khonliang-bus`, `agent_log:<agent_id>`), `since`, `lines` | `journalctl -u <unit-from-source>` / allowlisted log file, then egress filter |
| `deploy` | `dry_run`, `apply` | `repo` (registered name, from a target catalog that excludes the gateway, audit writer, helpers and bus control plane), `ref` (40-hex SHA reachable from `origin/main`) | `apply`: helper `gw-deploy <repo> <sha>` (§6.2). `dry_run`: unprivileged `gw-deploy-plan` run as `khonliang-gw`, which lists the changed files and services between the deployed SHA and `ref` and needs no privilege. |
| `agent_restart` | `apply` | `agent_id` (installed, from the bus registry), `op` (`restart`\|`stop`\|`start`) | broker job on `khonliang-agent@<agent_id>.service` (§6.2–6.3); the bus observes the new unit state |
| `config_edit` | `dry_run`, `apply` | `file` (a **named** agent-editable config from the policy), `base_sha256`, `ops` (typed field operations) | apply ops, field-allowlist and invariant check, atomic replace (§6.4) |
| `residency_policy_edit` | `dry_run`, `apply` | `base_sha256`, `ops` (file fixed) | same as `config_edit`, with the residency-policy field allowlist and invariants |
| `service_op` | `apply` | `unit` (from an allowlist of `khonliang-*` units), `op` (`restart`\|`start`\|`stop`\|`reload`) | helper `gw-systemctl <op> <unit>` |
| `db_reset` | `dry_run`, `apply` | `db` (registered name), `operation` (catalog entry, e.g. `reset_failed_entries`), `args` (typed per operation) | `apply`: helper `gw-db <db> <operation> …`, which takes a backup, then runs parameterized SQL in a transaction. `dry_run`: helper `gw-db-count <db> <operation> …`, which runs only the catalog's count query and returns one integer. The gateway gets no access to DB files. |

Not agent kinds, and handled by the operator directly:

- **Free-form commands as standalone proposals or privileged jobs.** No-shell
  execution and argv deny lists do not limit what an approved program can read
  or launch. For a registered workspace, §13 permits `shell_exec` only as an
  approved plan step, running as the unprivileged operator account. Missing
  privileged operations still need an FR for a new typed kind.
- **systemd manager and unit-definition changes** (`enable`, `disable`,
  `daemon-reload`, unit files, drop-ins). These decide what runs and as whom.
- **Edits to gateway policy, helpers, deploy hooks, bus launch specs and unit
  files**, and **deploys of the gateway, audit writer, helpers or bus control
  plane**. These are transitive inputs to enforcement (§4).
- Service **status** is a `read` source (`journal:<unit>` or a `status:<unit>`
  source), so it goes through the egress filter like any other read.

The gateway adds fields the proposer cannot set:

- `proposal_id` (ULID), `created_at`, `expires_at`;
- `proposer_uid`, `proposer_pid` from `SO_PEERCRED`, and `proposer_label`
  (client-reported session or agent id, informational only);
- `resolved`: the concrete targets (absolute file path, unit name, repo URL,
  DB path, helper argv) after lookup in the policy;
- `policy_version`: hash of the policy file in force at submit;
- `approval_digest` = sha256 of canonical JSON of
  `{kind, mode, params, resolved, policy_version}`.

**Payloads are typed, restricted and secret-free by construction.** Every
param has a declared type. A `config_edit` may only change fields on the
file's editable-field allowlist (§4), and each of those fields has a value
type (int range, enum, bool, or a string matching a narrow pattern). No
editable field holds a credential, so a well-typed payload cannot carry one
except as a narrow-pattern string. Secrets are referenced by name, never
inlined. As an extra gate, a payload that matches any redaction rule (§7.2) is
**rejected** (`rejected_by_policy: secret-in-payload`), never rewritten. The
accepted canonical payload (`kind`, `mode`, typed `params`) is the
**executable record**: those exact bytes are stored, shown to the approver and
executed. Free-text metadata (`reason`, `refs`, labels) lives outside the
executable record, passes the egress filter before it is stored, and never
influences execution. Rejected input is not stored, only the rejection rule
id.

## 4. Policy: rules per action kind

The policy file is **root-owned, mode `0644`**, and not writable by any agent
user or by `khonliang-gw`. The same applies to the helpers, the gateway's own
unit file and drop-ins, the broker and its catalog, deploy hooks and the bus launch
specs. Tim changes them by hand. The gateway reloads the policy on SIGHUP and
records the new `policy_version`.

Evaluation at **submit**: schema check → reject rules → auto-approve rules →
require-human. The first match wins. An unknown kind is rejected.
At **execution**: reject rules and target resolution run again under the
current policy. If the policy version or resolved targets changed since
approval, the proposal becomes `stale` and is not executed.

```yaml
reject:
  - id: secret-in-payload       # §3
  - id: unknown-target          # file/unit/repo/db/source/agent not in the allowlists below
  - id: unsupported-mode        # e.g. dry_run on agent_restart
  - id: deploy-unmerged
    kind: deploy
    match: {ref_not_on: origin/main}
  - id: db-op-not-in-catalog
    kind: db_reset

auto_approve:
  - id: reads
    kind: read                  # every read is egress-filtered (§7)
  - id: dry-runs
    match: {mode: dry_run}      # only reaches kinds that declare a dry_run handler

require_human:
  - id: default                 # everything else

config_files:                   # agent-editable, each with a schema validator
  bus_yaml: {path: "<fleet-root>/config/bus.yaml", schema: bus_config}
  residency_policy: {path: "<fleet-root>/config/residency-policy.yaml", schema: residency_policy}
read_sources:
  journal:tabbyapi: {unit: tabbyapi.service, profile: allowlist}
  journal:khonliang-bus: {unit: khonliang-bus.service, profile: default}
units: [khonliang-bus.service, …]
repos: {khonliang-bus: "https://github.com/tolldog/khonliang-bus.git", …}
approvers: {uids: [<tim-uid>]}
```

Each `config_files` entry also carries an **editable-field allowlist**
(dotted key paths with value types) and **semantic invariants**, for example
"`lazy_launch_timeout_s` is an int in 5..600". An op that touches any other
field is rejected. Fields that redirect authorization, execution, credentials
or output stay operator-only: launch commands, args, cwd, executable paths,
URLs, bind addresses, log dirs, auth settings and secret references. The first
allowlist for `bus_yaml` and the residency policy is part of Phase 2 and goes
to Tim for sign-off.

Allowlists replace deny-by-pattern for targets. The secret-path list in §7.1
remains as a second check.

## 5. Approval channel

The gateway owns its Mattermost integration. It uses a dedicated bot account
with a credential file readable only by `khonliang-gw`; it does not share the
credential with agents, notify-bridge or omp-worker. The operator configures
the server URL, channel, bot user ID and Tim's immutable Mattermost user ID
(§12.8). The gateway posts its own prompts, state updates and reminder digests.
A standalone proposal prompt includes the proposal ID, kind, resolved target,
reason, capped diff preview, `approval_digest` and expiry. All outgoing content
passes the §7 egress filter; the bot credential is never an output or read
source. omp-worker may mirror a proposal as a notification with instructions
to use one of the accepted approval paths.

**Trust boundary.** Neither omp-worker nor notify-bridge relays decisions.
notify-bridge runs as the shared `khonliang` uid, so a bridge-only socket
and single-use tokens held by that bridge would be forgeable by agents
before the Phase 4 per-agent uid split. Do not use either mechanism.
The bus and omp-worker answer tool are not approval paths. Do not use
interactive approval buttons: bridge button callbacks are forgeable
(`bug_khonliang-omp_4ff1d540`). Mattermost server integrity is part of the
approval trust base. Mattermost runs on the gateway host (`127.0.0.1:8065`
behind the configured HTTPS endpoint); loopback alone does not isolate it
from local agents. The chat path is staging-grade until the Phase 4
Mattermost revocations and acceptance checks pass (§10); use CLI approval
for production authority before then. Accepted approval paths:

1. **Local CLI** run by an approver uid: `khonliang-gateway show <id>` prints
   the full normalized request (the ops, the rendered before/after diff,
   resolved targets, digest).
   `khonliang-gateway approve <id> <approval_digest>` or `reject <id>` records
   the decision. The gateway checks `SO_PEERCRED` uid against `approvers`.
   Agent uids (`omp`, `khonliang`, `khonliang-gw`) can never be approvers.
2. **Mattermost thread reply:** on startup and every 60 s, the gateway polls
   the threads of its own recorded prompt posts directly through the
   authenticated Mattermost API over HTTPS. Read every page of each eligible
   recorded thread before processing the poll; process replies in ascending
   Mattermost `create_at`, then post ID order. Do not process a partial poll.
   An eligible root is a recorded, unedited top-level post that still exists
   in the configured channel and was authored by the configured gateway bot.
   Ignore the bot's own acknowledgments and state updates. Skip replies
   whose API `user_id` does not equal Tim's immutable configured ID: record
   diagnostics only (no reply text), with no decision outcome or bot response.
   A decision reply must be in that same channel, have `root_id` equal to the
   eligible root's post ID, be created strictly after that root, and not be
   edited or deleted. Require an empty `type` and reject posts with any of
   `props.from_webhook`, `props.from_bot`, `props.from_plugin`,
   `props.from_oauth_app`, `props.override_username`,
   `props.override_icon_url` or `props.override_icon_emoji` present, even if
   false or empty. Automation can post under its creator's
   user ID; matching the ID alone is insufficient. Mattermost's authentication
   of a qualifying post is the proof; visible names, mentions and quoted IDs
   are not authority. Use the persisted root binding for the proposal or plan
   ID, window and digest (§12.5). Durably record `applied` or `rejected:<rule>`
   for each of Tim's processed replies to an eligible root (§12.8). Never
   re-evaluate a processed ID, including rejected replies. Answer once
   in-thread after commit, with a safe rule-specific reason on rejection.
   No callback or token is involved.

For a standalone proposal, the complete reply is `approve` or `reject` with
an optional `: note` suffix on `reject`. CLI approval names the digest
explicitly; chat approval binds the digest stored with the root. In either
case a mismatch cannot authorize a decision and is logged. Expiry needs no
authentication.

Proposer feedback: the client returns `{proposal_id, state}` right away. The
proposer polls `khonliang-gateway status <id>`, which returns full detail only
to the proposer's uid and approvers, or waits on bus topic
`gateway.proposal.<id>` (state only). Nobody holds a connection open for
hours.

## 6. Executor: where it runs and how bypass is prevented

### 6.1 Host and user

The gateway runs on the prod host (tolltop-ai) as `khonliang-gw`, under a
systemd unit with `ProtectHome=yes`, `PrivateTmp=yes`, `ProtectSystem=strict`,
`NoNewPrivileges=yes` and `ReadWritePaths=` limited to the agent-editable
config directory, the gateway state dir and the private backup dir. Child
processes get a fixed `PATH` and environment, with no inherited secrets.

### 6.2 Privileged helpers

Anything that needs privilege goes through small helpers (`gw-deploy`,
`gw-systemctl`, `gw-db`, `gw-db-count`). They are root-owned, `0755`, installed
outside any agent- or gateway-writable path, and each validates its own
arguments against a root-owned catalog (registered repos, 40-hex SHAs,
allowlisted unit names, named DB operations).

Helpers are **not** run through sudo, because a sudo child would inherit the
gateway's mount sandbox and `NoNewPrivileges`. They are not started through
a polkit grant either: systemd authorizes transient-unit creation with the
same manage-units check, so a name or verb filter does not pin the unit
definition. Instead:

- **`khonliang-gw-broker`**: a small root daemon with a root-owned job
  catalog. It listens on a UDS and authenticates callers with `SO_PEERCRED`.
  Only `khonliang-gw` may call it. Jobs include start, stop and restart of
  `khonliang-agent@<id>` for installed agent ids. Calls are D-Bus `StartUnit`/`StopUnit`/`RestartUnit`
  on **operator-installed** units only, with mode `replace`. The broker never
  calls `StartTransientUnit` or sets unit properties, and callers pass no job
  settings.
- **One-shot requests**: the gateway hands the broker an approved but
  **unclaimed** request: id, `approval_digest`, typed args. The claim happens
  at the start boundary (below). The broker stores it in its own root-owned
  queue and atomically consumes it (rename to `consumed/` before starting the
  job). A request id runs at most once, even if the gateway crashes and
  retries. Replay is idempotent: asking for a consumed id returns its stored
  result or `running`, and never starts it again.
- **Per-request identity**: catalog jobs (deploy, db, count, import) run as
  per-request instances `gw-<job>@<request_id>.service` of operator-installed
  templates. The unit, its exit status and its captured output (capped at
  1 MiB) therefore belong to exactly one request. Lifecycle jobs on shared
  units (`khonliang-agent@<id>`, allowlisted service units) are tracked by the
  systemd **job** object returned by `StartUnit`/`StopUnit`/`RestartUnit`. The
  broker waits for that job's `JobRemoved` signal and records its result
  (`done`, `failed`, `canceled`, `timeout`) against the request.
- **Serialization**: the broker keeps a durable per-target queue in its own
  root-owned state, so conflicting requests stay serialized across gateway
  restarts. The gateway's per-target lock (§6.4) covers only gateway-local
  writes.
- **Authorization at the start boundary**: a queued request is not yet
  authorized to run. When it reaches the head of its queue, the broker calls
  `authorize_start(request_id)` on the gateway. The gateway re-runs the §4
  dispatch checks (expiry, `policy_version`, resolved targets, intentional
  stop gate) and has the audit writer commit the `approved | auto_approved →
  executing` claim. Only then does it acknowledge, and the broker starts the
  job only after that acknowledgement. If the gateway or the audit writer is
  unreachable, the request waits. If it expires while waiting, it is dropped
  as `not_started`. A failed check drops it with the matching state
  (`expired`, `stale`, …). The claim in §8 is therefore taken at the start
  boundary, not at enqueue. If the claim committed but the acknowledgement was
  lost, the broker never retries the start on its own. Recovery reports
  `not_started` only with proof that the job never started, and
  `outcome_unknown` otherwise.
- **Cancellation** cancels the request, not the service. A queued request is
  dropped and its result is `not_started`. A per-request job unit is stopped.
  A lifecycle job is cancelled with `CancelJob`, and the managed service is
  left in whatever state systemd reports. Any work that may have started is
  `outcome_unknown` unless the job or unit reports completion (§9).
- Each catalog job runs in its own unit with its own user, sandbox and
  `ReadWritePaths=`. For example, `gw-db-count` runs as a read-only DB user
  with only the catalog count queries. `systemctl`, `khonliang-deploy` and
  shells are never granted to `khonliang-gw`, and helpers read nothing from
  agent-writable locations.

`gw-deploy` runs **operator-owned deploy logic only**. It never runs, as root,
code supplied by the repo (scripts, hooks, build steps, package install
hooks). The handoff from build to activation works like this:

1. **Fetch** (trusted job, `gw-fetch@<request_id>`): fetches the registered
   repo into a root-owned checkout, verifies that `HEAD` is the approved SHA
   and is reachable from `origin/main`, and records the tree hash.
2. **Build** runs as `khonliang-build`, a credential-free user, in a
   sandboxed per-request unit with no network. It sees the checkout
   read-only and writes only to a fresh output dir.
3. **Freeze**: once the build unit has exited (`KillMode=control-group`, so
   no `khonliang-build` process remains), the importer job renames the output
   dir into root-owned handoff space and makes it root-owned and read-only
   **before** reading anything. The build identity cannot modify it after
   that point.
4. **Import**: the importer computes the manifest itself and binds it to the
   request id, the approved SHA and the build unit's invocation id. Any
   build-written manifest is an inventory hint only. It copies only regular
   files that match the catalog's release layout for that repo into
   root-owned staging, and rejects symlinks, hard links, device files,
   setuid/setgid bits and ownership metadata.
5. **Activate**: the importer switches the release symlink in root-owned
   staging, then the broker restarts the repo's allowlisted units. Installed
   code runs only as the service's declared unprivileged user. The gateway
   never writes release dirs.

The target catalog cannot name the gateway, the audit writer, the helpers, the
bus control plane or their dependencies. Changes to those components are
operator operations.

### 6.3 Bus lifecycle routes are a bypass today

The bus serves `POST /v1/install`, `DELETE /v1/install/{id}` and
`POST /v1/install/{id}/{start,stop,restart}` without authentication
(`bus/server.py`, "agent lifecycle" routes) on both TCP (`0.0.0.0`) and UDS.
`install` sets the command, args and cwd used to launch an agent. Anyone who
can reach the bus can therefore run code as `khonliang` and restart any agent,
whatever the gateway does. Before `agent_restart` is gated:

- the start/stop/restart routes are removed: the gateway, through the broker,
  is the **single dispatch owner** for agent processes. The install and
  uninstall routes become an operator-only CLI that writes the root-owned
  launch catalog and installs the `khonliang-agent@<id>` instance;
- the supervisor runs as its own uid (`khonliang-bus`, §2) with a private DB,
  so agents running as `khonliang` cannot reach the launch specs;
- the agent-facing MCP tools for start/stop/restart/install are removed, or
  return a pointer to the gateway;
- launch specs live in the root-owned launch catalog, not the bus DB.

The supervisor keeps the **decisions** and gives up **dispatch**. Boot
autostart, crash restart, lazy launch, idle stop and failed-cold-start cleanup
are requests to the gateway (`supervisor_start`, `supervisor_restart`,
`lazy_start`, `supervisor_stop`), which are preauthorized, audited and
dispatched through the broker. They are audited as `auto_approved`
`agent_restart` proposals with actor `policy:supervisor` or
`policy:lazy-launch`. The supervisor's reconciliation reads systemd unit state
and does not dispatch anything itself. A stop requested through an approved
`agent_restart op=stop` is recorded durably as an **intentional stop**. While
it is set, the gateway refuses every automatic start for that agent
(`supervisor_start` at boot, `supervisor_restart` after a crash, and
`lazy_start`), including requests already queued, through the
`authorize_start` check. A later approved `start` clears it.

This is a separate bus change, tracked as `bug_khonliang-bus_bd5d7d30` so it
can land first.

Process ownership: today the supervisor starts agents with `Popen` in its own
process (`bus/server.py`, `_start_process`), so moving the bus to its own uid
would give children that uid. In Phase 4 the supervisor launches agents
through `khonliang-agent@<agent_id>.service` units instead: an operator-owned
template with `User=khonliang` and a clean environment. The bus has no direct
privilege over those units: every start, stop and restart goes through the
gateway, which dispatches through the broker. Lazy launches triggered by public skill calls (`lazy_eligible`) start a
unit the operator has already installed, so they are **preauthorized**. The
bus requests them from a gateway endpoint, `lazy_start(agent_id)`, open to
peer uid `khonliang-bus` only. The gateway re-checks that the agent is
installed and `lazy_eligible`, records an `auto_approved` `agent_restart`
proposal (actor `policy:lazy-launch`), and enqueues it with the broker, which
claims it through `authorize_start` (§6.2). If the audit writer or the gateway is down, the lazy launch fails
with the bus's existing clean cold-launch error. Registration metadata sent by
agents never grants lifecycle authority.

Scope limit: managed agents share the `khonliang` uid, so they can signal one
another's processes directly. The lifecycle guarantee covers bus-managed
start/stop/restart and launch specs. It does not cover same-uid signals until
agents get distinct uids (open question 9).

### 6.4 Config edits

The config directory is owned by `khonliang-gw` after Phase 4 and readable by
`khonliang`. No other writer exists, so the base check means something.
Steps, all relative to one directory fd opened with
`openat2(RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS)`:

1. Take the per-target lock: an exclusive `flock` on
   `<gateway-state-dir>/locks/<canonical-target-name>.lock`. This is the same
   lock §9 uses. It is keyed by name, so it survives the rename, and it is held
   from before step 2 through step 5.
2. Open the target, check that it is a regular file, and compare its sha256
   with `base_sha256`. A mismatch gives `conflict`.
3. Apply the ops in memory, check that only allowlisted fields changed, and
   run the type checks and semantic invariants.
4. Write the result to a temp file in the same directory and `fsync` it.
   Copy the old file to the private backup store and give it an opaque
   `backup_id`.
5. `renameat` the temp file over the target and `fsync` the directory.

### 6.5 Remaining bypasses until Phase 4

- Agent users keep sudo, journal group membership (`systemd-journal`/`adm`)
  and write access to config until Phase 4 revokes them. Phase 4 also ends
  existing sessions so old group memberships do not persist.
- `khonliang` owns fleet runtime data (e.g. the bus DB). Phase 4 separates
  runtime data from prod config.

## 7. Egress filter

One filter runs on **every field that leaves the gateway or enters the audit
log**: read output, helper stdout/stderr, dry-run output, error text,
notification previews, bus events, artifacts and every audit column
(`reason`, `refs`, labels, idempotency keys, `detail_json`).

**Private execution state** is separate and never exposed: the broker's raw
captures, the gateway spool, request files and config backups. It is readable
only by root or `khonliang-gw`, and kept for a bounded time (default 30 days).
Agents see only filtered projections and opaque ids such as `backup_id`.

### 7.1 Blocked secret reads

Reads only reach **named sources** (§4), so arbitrary paths are already
impossible. As a second check, any resolved file or unit is refused if it
matches `secret_paths`:

- `**/.env`, `**/.env.*`, `<prod-env-dir>/*.env`
- `**/*.pem`, `**/*.key`, `**/id_rsa*`, `**/id_ed25519*`, `/home/*/.ssh/**`
- `**/.netrc`, `**/.git-credentials`, `**/credentials*.json`, `**/secrets/**`
- the TabbyAPI token file (path to be confirmed by Tim; not read for this
  design)
- the gateway policy, helper catalogs, DB credential files and backup store

File sources are opened with `openat2(RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS)`
from a dirfd of their protected root and must be regular files.

### 7.2 Redaction

Each source has a profile:

- **`default`**: values matching the rules below are replaced with
  `<redacted:RULE_ID>`, and the rest of the line is kept.
- **`allowlist`** (TabbyAPI and any source known to print credentials): deny
  by default. Only records that positively match a declared safe record type
  (for example request-log lines, model load and unload events, errors with a
  known shape) are emitted, and only their declared fields. Everything else,
  including unknown, wrapped and continuation lines, is replaced with
  `<record dropped>`. The `default` rules still run on emitted fields. The
  safe record types for TabbyAPI are defined from upstream source and docs,
  not from prod logs.

| rule id | pattern (sketch) | covers |
|---|---|---|
| `kv-secret` | key names containing `api_key`, `admin_key`, `secret`, `token`, `password`, `passwd`, `private_key`, bare or `"quoted"`/`'quoted'`, followed by `:` or `=`; the value is redacted up to end of line, or to the closing quote for quoted values (including values with spaces) | TabbyAPI `api_key:` / `admin_key:` lines, YAML/INI/env, JSON |
| `dotenv` | `NAME=value` where NAME matches `KEY\|TOKEN\|SECRET\|PASS\|CREDENTIAL` | `.env` content printed by a service |
| `bearer` | `Authorization:` headers and `Bearer <token>` | HTTP auth in logs |
| `url-creds` | `scheme://user:pass@` | DSNs, git remotes |
| `github` | `gh[pousr]_…`, `github_pat_…` | GitHub tokens |
| `sk-style` | `sk-…` (20+ chars) | OpenAI/Anthropic-style keys |
| `aws` | `AKIA…`/`ASIA…` (16 chars) | AWS key ids |
| `jwt` | three base64url segments starting `eyJ` | JWTs |
| `pem-block` | `-----BEGIN … PRIVATE KEY-----` to `-----END …-----` | private keys |
| `hex-near-key` | 32+ hex/base64 chars on a line with a key-ish word | unlabelled keys printed after a label |
| `known-values` | exact match against the current values of registered secrets | formats no regex anticipates (open question 3) |

Size: captures are bounded per kind (default 1 MiB). If output exceeds the
bound, or the filter errors or times out, the agent gets an error with **no
partial content**, and the event records `filter_error` or `output_too_large`.

Tests (Phase 1) use a synthetic fixture corpus only: fake keys in each format;
quoted, multi-line, malformed and size-boundary cases; a synthetic
TabbyAPI-style startup block with fake `api_key:` and `admin_key:` values,
including a key on its own continuation line and an unlabelled standalone key
line, none of which may survive the `allowlist` profile; labelled formats
that the `default` profile must redact; and ordinary log lines that **must
survive**, so the filter stays useful. The `default` profile is only claimed
to catch the formats in the table.

The profile follows **provenance, not route**. Every source that carries
TabbyAPI output, or mixes output from several services, uses the `allowlist`
profile: its journal, `status:` output, agent logs that capture its stdout,
and any artifact derived from those. A source with no safe-record projection
yet is disabled, not served with `default`.

The filter is a library, so the bus log skills and the log agent can adopt it
later (follow-up FR).

## 8. Audit log

Writer: a separate tiny process, `khonliang-audit` (own user), which accepts
append requests from `khonliang-gw` over a UDS and owns the SQLite file at
`<audit-state-dir>/audit.db`. The gateway can append but cannot rewrite,
delete, or replace the DB. The writer computes a hash chain and periodically
publishes the chain head to the bus and to the notify-bridge daily digest as
an external anchor (open question 10). The chain covers the proposal row:
the first chain entry for a proposal is the `proposed` transition, whose
`detail_json` holds the sha256 of the immutable proposal row. The anchor
therefore binds what was approved, not just its state changes.

The proposals table is also the **protected payload store**. On restart, the
gateway restores pending proposals through the writer's authenticated read
API (peer uid `khonliang-gw` only). Agents read audit data only through the
gateway (§5 access rules), never from the DB.

```sql
CREATE TABLE proposals (
  proposal_id      TEXT PRIMARY KEY,           -- ULID
  kind             TEXT NOT NULL,
  mode             TEXT NOT NULL,
  params_json      TEXT NOT NULL,              -- canonical; secret-free by §3
  resolved_json    TEXT NOT NULL,
  policy_version   TEXT NOT NULL,
  approval_digest  TEXT NOT NULL,
  reason           TEXT NOT NULL,
  refs_json        TEXT NOT NULL DEFAULT '[]',
  idempotency_key  TEXT,
  proposer_uid     INTEGER NOT NULL,
  proposer_pid     INTEGER,
  proposer_label   TEXT,
  created_at       REAL NOT NULL,
  expires_at       REAL NOT NULL,
  UNIQUE (proposer_uid, idempotency_key)
);

CREATE TABLE transitions (                     -- state machine; one row per state change
  seq              INTEGER PRIMARY KEY AUTOINCREMENT,
  proposal_id      TEXT NOT NULL REFERENCES proposals(proposal_id),
  at               REAL NOT NULL,
  from_state       TEXT,
  to_state         TEXT NOT NULL,              -- proposed|pending_approval|auto_approved|approved|rejected|
                                               -- rejected_by_policy|expired|stale|executing|
                                               -- succeeded|failed|conflict|outcome_unknown
  actor            TEXT NOT NULL,              -- policy:<rule>|uid:<n>|mattermost:<tim-user-id>/<post_id>|gateway
  detail_json      TEXT NOT NULL DEFAULT '{}', -- filtered: exit code, duration, capped output, backup_id
  prev_hash        TEXT NOT NULL,
  hash             TEXT NOT NULL
);

CREATE TABLE diagnostics (                     -- non-state events: notify_failed, digest_mismatch, ignored_reply
  seq              INTEGER PRIMARY KEY AUTOINCREMENT,
  proposal_id      TEXT,
  at               REAL NOT NULL,
  event            TEXT NOT NULL,
  detail_json      TEXT NOT NULL DEFAULT '{}'
);
```

Idempotency: the same `(proposer_uid, idempotency_key)` with the same
`approval_digest` returns the existing proposal. With a different digest it
is rejected.

Execution claim: the **writer** performs the claim `approved | auto_approved →
executing` as one conditional transaction, and acknowledges only after
commit. The gateway starts the side effect only after that acknowledgement.
Each proposal therefore executes at most once. The dispatch-boundary checks
run under the per-target lock and a shared policy lock that SIGHUP reload
takes exclusively: not expired, `policy_version` current, resolved targets
unchanged. They run immediately before the claim, and the claim transaction
re-checks `expires_at`.

Writer loss after claim: the gateway appends the outcome to a local spool
(`<gateway-state-dir>/spool/`, fsynced) and replays it to the writer when the
writer returns. Replay is idempotent, keyed by proposal id and transition.

Recovery is per handler and never replays a mutation. Each handler reports
`not_started` only with positive evidence; anything else is
`outcome_unknown`:

- **Broker jobs**: the broker's record for the request decides. Never
  received, or dropped before `authorize_start` → `not_started`. Still queued
  → stays tracked (it will pass through `authorize_start` again). Running →
  keep tracking its unit or job. Finished with a result → that result.
  Started, but no result can be established → `outcome_unknown`. A cancelled
  request is never reported as success. It is `not_started` only when the
  broker proves it never started, and `outcome_unknown` otherwise.
- **Config edits** (gateway-local): before the rename, the gateway spools an
  intent `{proposal_id, path, base_sha256, new_sha256, backup_id}`. At
  recovery, the current file hash decides: equal to `new_sha256` →
  `succeeded`, equal to `base_sha256` → `not_started`, anything else →
  `outcome_unknown`. With no intent entry, no write was attempted, so the
  result is `not_started`. A target is recovered before the gateway accepts
  its next write. While a target is `outcome_unknown`, the gateway keeps the
  intent entry and backup as evidence, beyond the normal retention limit, and
  refuses new writes to that target until Tim resolves it.

Access: proposal detail is readable by the proposer uid and approvers. Bus
events carry only id, kind and state. Retention: keep everything; captured
output is capped in `detail_json`. For `shell_exec`, audit only output
metadata and keep the tail separately for seven days (§13.4).

## 9. Failure and timeout behaviour

| situation | behaviour |
|---|---|
| Gateway down | Client returns an error. No fallback to direct execution. |
| Gateway cannot reach Mattermost | Proposal stays `pending_approval`; retries with backoff; `notify_failed` in diagnostics. CLI approval still works (§5). |
| Audit writer down | Gateway refuses new proposals and executions (no unaudited actions). Reads also fail closed. |
| No decision before `expires_at` (default 48 h, per-kind override) | `expired`, never executed. Proposer resubmits. |
| Approval digest mismatch | Ignored; `digest_mismatch` in diagnostics. |
| Policy version or resolved target changed between approval and execution | `stale`, not executed; re-approval needed. |
| `config_edit` base hash mismatch | `conflict`, not applied. |
| Patch or schema validation fails | `failed`, file untouched. |
| Helper job exceeds per-kind timeout (deploy 15 min, service_op 2 min, db_reset 5 min) | Gateway asks the broker to cancel the request (§6.2: drop if queued, stop the per-request unit, or `CancelJob` for lifecycle jobs) → `outcome_unknown` unless the job or unit reports completion (stopping does not prove a half-done deploy is consistent). Human notified; reconciliation is a manual check plus, if needed, a new proposal. |
| Non-zero exit | `failed` with exit code and filtered stderr. No automatic retry or rollback. Config rollback is a new typed `config_edit` (ops that restore the prior values, which the gateway can prefill from the `backup_id`) and needs approval like any edit. Deploy rollback is a new `deploy` of the previous SHA. DB rollback is operator-only. |
| Gateway restarts | Pending proposals survive (stored payload is the executable payload, §3). Each proposal in `executing` is recovered by its handler's rule (§8): spool replay first, then the broker record or the config intent. `outcome_unknown` notifies Tim. Nothing is re-executed. |
| Concurrent proposals on one target | Executions serialized by the broker's durable per-target queue (broker jobs) or the gateway's per-target lock (config edits); stale config edits caught by the base hash. |
| Egress filter error or oversize output | Error with no partial content; `filter_error` / `output_too_large`. |

## 10. Rollout phases

0. **This proposal**, reviewed. Tim answers the open questions.
1. **Read path + egress filter (staging).** Gateway, `khonliang-audit`, client,
   `read` kind with named sources and the `allowlist` profile for TabbyAPI,
   fixture corpus. Agents are told to use `gateway read` for journals. Raw
   journal access still exists, so this is not yet a guarantee.
2. **Proposals + approvals for `config_edit` / `residency_policy_edit`
   (staging).** Policy engine, CLI and direct Mattermost approval (§5),
   omp-worker mirroring, §6.4 write path, backups. Agents keep direct access,
   but AGENTS.md says to use the gateway (replacing today's "write what you
   would run into the FR and stop").
3. **Bus control-interface change (§6.3), then `agent_restart`, `service_op`,
   `deploy`, `db_reset`** with their helpers.
4. **Enforcement** (prod change, performed or approved by Tim): revoke agent
   sudo and journal group membership, end existing sessions, move config
   ownership to `khonliang-gw`, make policy/helpers/units root-owned, separate
   runtime data from config, remove the bus lifecycle routes from TCP.
   For Mattermost approval, isolate the database, server config and `mmctl`
   local-mode socket from agent uids. Revoke agent-held system-admin and
   impersonation-capable tokens. Disable plugins that copy posts under other
   users' identities, and remove `system_admin`, `manage_others_bots` and
   permission to create tokens for others from both agent bots and the
   gateway bot. Remove Tim-owned incoming/outgoing webhooks and slash
   commands that can post to the approval channel, or lock them to other
   channels. Inventory OAuth apps Tim has authorized and revoke any grant
   that lets an app post to the approval channel as Tim.
   **Acceptance check**, run once after Phase 4:
   - an agent's direct write to a gateway-managed config file fails;
   - an unapproved `config_edit` proposal does not change the file;
   - an approved one does, and the audit log shows proposal, approver and
     outcome;
   - agents cannot retrieve protected TabbyAPI records through any route:
     raw journal, bus log skills, the log agent, copied log files or bus
     artifacts. The check asserts that no protected record comes back, not a
     particular exit status. Any alternate source found is closed or moved
     behind the gateway first;
   - `gateway read journal:tabbyapi` returns useful lines, with neither key
     present (checked by a fixture-based test plus a manual check by Tim,
     since agents must not see the real keys);
   - verify that agent uids cannot write Mattermost's DB or server config or
     connect to the `mmctl` local-mode socket; inventory agent-held tokens to
     confirm none grant system-admin or impersonation capability. Confirm no
     post-copying plugins are enabled and neither agent bots nor the gateway
     bot has `system_admin`, `manage_others_bots` or permission to create
     tokens for others. Inventory Tim's incoming/outgoing webhooks and slash
     commands and the OAuth apps Tim has authorized. Confirm that none can
     post as Tim to the approval channel. A normal Tim reply can authorize
     the recorded decision; a reply marked as automated cannot, and a reply
     from anyone else does not elicit a bot response;
   - an inventory of privileged routes agents can still call is done, and
     each is disabled or operator-only. It includes the bus webhook mutators,
     which use stored tokens behind unauthenticated bus routes when enabled.
     Legacy log and artifact routes that conflict with the guarantee are
     closed before sign-off, not deferred.
5. **Tuning.** Expand auto-approve rules based on audit data.

Phases 1–3 are development work in PRs. Phase 4 changes users, groups, sudoers, the broker catalog
and file ownership on prod. Agents write it up and do not execute it.

## 11. Open questions for Tim

1. **Repo placement**: `bus/gateway/` in khonliang-bus (shares envelopes), or
   a separate `khonliang-gateway` repo? This doc leans separate: it runs as a
   different user, and it should not share a process or deploy path with the
   bus.
2. **Approver identity**: which Unix user(s) are approvers? Can notify-bridge
   verify an inbound reply's sender well enough to count as approval, or is
   the CLI the only path?
3. **Known-value redaction**: may the gateway load current secret values (e.g.
   TabbyAPI keys) into memory for exact-match redaction? It catches more, but
   makes the gateway a secret holder.
4. **Auto-approve scope**: besides reads and dry-runs, anything auto-approved
   from day one (e.g. restarting non-core agents)?
5. **Expiry default**: is 48 h right?
6. **Phase 4**: timing, and who runs the user/group/sudoers/broker/ownership
   change?
7. **DB reset catalog**: which named operations go into the first catalog
   (e.g. which DB and table the FAILED-entry reset targets)?
8. **TabbyAPI**: the token file path for `secret_paths`, and whether TabbyAPI
   can stop logging keys at startup. Fixing it at the source should happen
   alongside the filter, not instead of it.
9. **Per-agent identity**: is uid-level attribution enough for fleet agents,
   all of which run as `khonliang`, or should agents get distinct uids or
   per-agent client credentials?
10. **Audit anchoring**: is publishing the hash-chain head to the bus plus the
    daily digest enough, or should the chain head go somewhere off-host?

### Resolutions (approved by Tim, 2026-12-26)

1. **Repo placement**: Put the gateway, broker, audit writer and client in
   `tolldog/khonliang-gateway`, with an operator-only deploy path separate from
   the bus. Rationale: deploying the bus must not change gateway enforcement.
2. **Approver identity**: Make Tim the sole approver: allow only his operator
   Unix UID on the CLI socket and bind the immutable Mattermost user ID of
   `tolldog` in operator-owned gateway policy. The gateway's own bot posts
   prompts and reads their threads directly. Accept chat decisions only
   from Tim's authenticated, unedited replies to recorded bot prompts as
   specified in §5; never trust bridge relays or callbacks. Audit both paths.
   Tim may also sign a conditional
   approval in advance (for example, "merge if checks and independent review
   pass"). omp-worker or the coordinator may trigger the covered action, but
   the gateway approves it only after verifying Tim's signed approval and
   independently checking the stated conditions against CI, review or test
   evidence it reads directly for the exact action and revision. The audit
   record links the decision to Tim's signed approval and the evidence used;
   agent claims and omp-worker's judgment never count as approval.
   Rationale: Tim can authorize routine follow-through without delegating
   the approval decision to an agent.
3. **Known-value redaction**: Disable `known-values` by default; do not load
   live secrets into the gateway. Require deny-by-default safe-field
   allowlists for credential-bearing sources and disable sources without one.
   Rationale: The gateway can drop unsafe output without acquiring the keys.
4. **Auto-approve scope**: Start with filtered allowlisted reads, declared
   non-mutating dry-runs and §6.3's narrowly preauthorized supervisor/lazy
   lifecycle actions; add only restarts of explicitly allowlisted non-core
   staging agents, never `start` or `stop` at agent discretion. Also
   auto-approve actions that match the next step of an unexpired plan
   signed by Tim: a named chain of actions with bounded targets, verifiable
   conditions and an expiry. The gateway independently verifies the step's
   conditions before authorizing it and records the plan ID for every
   plan-scoped auto-approval. Actions not covered by a qualifying plan step
   fall back to the normal rules. Production mutations, irreversible
   changes, merges and deploys require Tim's authority, whether direct or
   signed in advance; secret access or changes stay operator-only. Audit
   every decision and execution, including automatic ones.
   Rationale: Routine work proceeds without a prompt while consequential
   changes stay under Tim's control.
5. **Expiry default**: Keep the 48-hour default from submission, with no
   overrides initially; approval does not extend it, and work that has not
   started by expiry needs a new proposal. Rationale: Tim has time to respond
   asynchronously without leaving indefinite authority in the queue.
6. **Phase 4**: Tim runs one scheduled prod cutover after Phases 1–3 pass in
   staging; agents prepare the runbook and rollback checklist. Ship the
   bus-lib and deploy client changes before #67, treating its lifecycle
   token as interim hardening only. At cutover, remove the lifecycle
   mutators from both TCP and UDS, make the gateway/broker the sole dispatch
   path, and complete the §10 access revocations and acceptance checks before
   calling enforcement live. Rationale: #67 closes the unauthenticated
   routes in `bug_khonliang-bus_bd5d7d30` but does not exclude agents that
   share the bus UID.
7. **DB reset catalog**: Start with one entry, `reset_failed_entries`, scoped
   to one operator-registered DB and table and a bounded list of explicit
   entry IDs still in `FAILED` state. Leave the entry disabled until Tim
   pins the DB, table and retry state in the catalog; dry-run returns only a
   count, and apply requires Tim, a backup and one transaction.
   Rationale: Routine recovery is bounded and reviewable without exposing
   arbitrary SQL or guessing the production schema.
8. **TabbyAPI**: Default `secret_paths` to TabbyAPI's `api_tokens.yml` under
   its operator-configured working directory; Tim pins the resolved absolute
   path from the service configuration without opening the token file. Set
   [`logging.log_auth_keys: false`](https://github.com/theroyallab/tabbyAPI/blob/main/config_sample.yml)
   and retain the §7 `allowlist` profile. Rationale: Suppressing keys at the
   source and filtering output protect against different failure modes.
9. **Per-agent identity**: Assign each managed agent its own operator-managed
   Unix UID in Phase 4 and bind its installed agent ID to that UID in the
   root-owned launch catalog; keep `khonliang-bus` separate and do not issue
   per-agent credentials. Rationale: Peer credentials then identify agents
   without shared-UID impersonation or another set of secrets to rotate.
10. **Audit anchoring**: In addition to the bus and daily digest, publish the
    audit instance ID, latest sequence number and chain head hourly to an
    off-host append-only store controlled by Tim; alert Tim after two missed
    hourly anchors and send no proposal content. Rationale: A separate
    retention boundary makes prod-local history rewrites detectable.

- Worker follow-up ([omp #40](https://github.com/tolldog/khonliang-omp/pull/40)): Expired unsupervised questions now report the worker as blocked.
- Worker merge scope ([omp #43](https://github.com/tolldog/khonliang-omp/pull/43)): Only `git merge --no-edit origin/main`, `git merge --ff-only origin/main` and `git merge --abort` are allowed.

## 12. Plans, approval templates and precedent

A plan authorizes follow-through on a direction Tim has reviewed, not a new
capability or an open-ended grant to run commands. A `shell_exec` step binds
a specific command and workspace (§13). The gateway owns matching,
verification, dispatch and audit. The coordinator owns implementation and
review scheduling.

### 12.1 Template catalog

Load `templates/*.yaml` from the operator-owned policy directory (§4). Each
file declares a unique name, an immutable positive integer version, typed
slots, and named steps with a kind, parameter bindings, dependencies, condition
IDs and a cap on executions. Changing a template requires a new version.
Validate the catalog on load: unknown slots, kinds, conditions and bindings,
cycles, and bindings that widen a slot's bounds are errors. Conditions are
named gateway predicates, not expressions, hooks or shell commands.

| Slot | Type and bounds |
|---|---|
| `refs` | 1–16 distinct §3 tracker IDs (`fr_`, `milestone_`, `bug_` or `dogfood_`) when supplied; required except for `shell_exec` plans; no arbitrary URLs |
| `repos` | 1–8 distinct registered GitHub repo IDs; each step selects one of these |
| `pr_selector` | One `{repo, number}` with a positive 32-bit PR number, or `{repo, head_pattern}` scoped to the same upstream repo; ASCII branch name or literal prefix with a single trailing `*`, 128 bytes max, under a namespace allowed for the proposer by operator policy. Base branch is fixed to `main` |
| `deploy_target` | Registered `{repo, host}` pair, repo equal to the merge step's repo, host fixed to `tolltop-ai`; only present for the deploy template |
| `agents` | 0–8 distinct agent IDs from the deploy host's operator allowlist; only present for the deploy template |
| `workspace` | Absolute path lexically beneath the configured workspace root; `shell_exec` only |
| `argv` | 1–64 strings, each at most 4,096 bytes and with no NUL; `shell_exec` only |
| `timeout_s` | Integer 1–3,600 seconds; `shell_exec` only |
| `head_sha` | Optional full commit SHA; `shell_exec` only; pins HEAD and requires a clean tree at dispatch |

`pr-delivery` specifies: implement on the branch selected by `pr_selector` →
arrange independent review → `merge: pr_merge`, with `pr_checks_pass`,
`independent_review` and `pr_mergeable` conditions. Setup and review are
coordinator tasks, not executable gateway steps; the gateway does not trust
the coordinator's claim that either is complete. `pr-delivery-deploy` adds
`deploy: deploy`, dependent on `merge`, with `merged_sha_on_main` and
`host_idle`; it emits one `restart-<agent_id>: agent_restart` per listed
agent, each dependent on `deploy` with `agent_installed`. The deploy `ref`
binds to `merge.result.merge_sha`, never to a caller-chosen commit. A catalog
entry can add conditions but cannot remove the mandatory checks in §12.3.
Both initial templates set `max_executions: 1` on every executable step.
The `shell_exec` template is plan-only: it contains exactly one
`shell_exec` step with `max_executions: 1`. It may declare an `argv_prefix`
field containing a literal argv prefix that the step's `argv` must match.

### 12.2 Plan identity and bounds

The gateway instantiates a template into an immutable plan. Its canonical
JSON content has `schema_version`, `template: {name, version, digest}`,
`policy_version`, `refs`, `repos`, `title`, `direction_summary`, and `steps`.
Each step has `{step_id, kind, params, resolved_targets, depends_on,
conditions, max_executions}`. `params` contains only exact values, a bounded
PR selector, or a typed reference to a dependency's audited output.
`resolved_targets` pins operator catalog bindings such as the GitHub repo ID,
the deploy host and the installed agent ID. Filter display text before
canonicalizing it (§7); cap the title at 160 bytes and summary at 2 KiB.
Reject unknown fields and secret-bearing executable input (§3). Sort
set-valued arrays by their stable IDs and sort steps by `step_id`; serialize
using RFC 8785 canonical JSON. `plan_digest` is the lowercase SHA-256 hex of
those UTF-8 bytes. Persist those bytes, not a reconstruction from current
policy. The gateway assigns the submitted plan a ULID `plan_id`.

The plan envelope includes `created_at`, `proposer_uid`, and the current
window's `expires_at`. Time bounds are authority metadata, outside the
content digest so that renewal can authorize identical content. The first
window expires 48 hours after submission; approval does not extend it
(§11 resolution 5). No window may exceed seven days from opening. A decision
binds the plan ID, digest and specific window, including its expiry. Changing
any canonical content requires approval of a new digest, not a renewal.

### 12.3 Gateway-verified conditions

- **`pr_merge`:** Read the open, non-draft PR from GitHub using its registered
  repo identity, within the plan's repo set. Match the PR number or the
  bounded same-repo branch selector and require base `main`. Read all pages
  of check runs and commit statuses on its exact head SHA. Require the latest
  run of each check (keyed by publisher App and check identity) and the
  latest status per context to be successful; queued, missing required,
  incomplete, skipped, neutral and failing results do not count. Also
  require a successful GitHub Actions workflow run on that SHA matching at
  least one operator-configured required workflow ID for the repo, and
  require every workflow designated required to be present and successful.
  A user-posted status cannot stand in for that workflow. For reviews,
  group by immutable GitHub reviewer user ID, take the latest submitted
  `APPROVED`, `CHANGES_REQUESTED` or `DISMISSED` review for each reviewer
  (ordered by submission time, then review ID), and ignore comments and
  pending reviews. No reviewer may have an outstanding `CHANGES_REQUESTED`,
  even from an older head. For `independent_review`
  (`fr_khonliang-bus_656553f3`), the gateway requires a surviving GitHub
  `APPROVED` review whose `commit_id` equals the exact current PR head SHA.
  The reviewer's user ID must be in `policy.independent_reviewer_ids` and
  must differ from the PR author's. Configure the allowlist with user ID
  `374437404` (`khonliang-reviewer[bot]`, GitHub App ID `6423444`).
  As an additional layer, the bot approves only when enabled by config,
  the review is complete, and all findings are nit severity or
  lower. It pins `commit_id` to the reviewed head, rechecks the head before
  submitting approval, and never approves its own PRs
  ([khonliang-reviewer #87](https://github.com/tolldog/khonliang-reviewer/pull/87)).
  Codex, Copilot and human `COMMENTED` reviews do not count. Require GitHub
  to report the PR mergeable. Re-read the PR at dispatch and require
  the same head, base, selector match and mergeable state; pass that verified
  head as a server-enforced compare-and-merge guard (§12.4). Missing,
  ambiguous or unavailable evidence fails closed.
- **`deploy`:** Require a successful `merge` outcome with the exact squash
  commit SHA from GitHub, the repo in the plan's repo set, and the registered
  `tolltop-ai` target unchanged. From the trusted remote, refresh
  `origin/main` and verify that the SHA is reachable from it. The gateway
  must get an authoritative host-scoped admission barrier from the dispatcher
  and OMP idle picker. When a deploy is otherwise ready, begin a drain:
  hold new dispatcher admissions and OMP turns on that host, let already
  admitted dispatcher entries run to completion and in-flight OMP turns
  finish without preemption, then verify the dispatcher queue is empty,
  no dispatcher work is active and no OMP worker is mid-turn. Work arriving
  during the drain stays outside the host's admitted queue. On drain timeout
  (operator-configured, default 30 min), release the barrier and retry later
  with backoff while the plan is eligible and has drain attempts left. Before
  holding admissions, the audit writer records each drain start in a plan
  event with its window number and attempt ordinal. Cap starts per plan
  window (operator-configured, default 3); changing the request key or
  restarting the gateway does not reset the count. Include attempts used,
  the cap and whether the step is parked in Tim's reminder digest. After
  the final timeout, park the step and its dependents until Tim renews
  the window or narrows the plan to remove the parked work (§12.5–12.6).
  No execution slot has been claimed. Release the barrier promptly if the plan
  becomes ineligible. Once idle, hold the barrier through activation;
  record ownership against the durable broker request and recover its state
  before resuming admissions. Missing host telemetry is not idleness. The
  initiating worker can submit asynchronously and finish its turn during
  the drain.
- **`agent_restart`:** Require `op=restart`, the exact agent ID in the plan's
  allowlist, and confirmation from the trusted installed registry that the
  agent is still installed on the bound host. Verify the §6.3 intentional
  stop and dispatch policy where applicable. Agent registration metadata and
  proposer-supplied evidence never grant authority.
- **`shell_exec`:** Require an enrolled repo in the plan's repo set, a
  lexically valid workspace beneath the configured workspace root, and
  valid, exact argv and timeout (§13.4). Require an approved plan in its
  current window. The gateway does not read worktree metadata; the root
  runner verifies the worktree and repo before starting the command. No CI
  or review evidence is required for this kind.

### 12.4 Step execution

Agents submit `execute plan P step S with params` through the gateway client
(§12.8). The gateway authenticates by peer uid; only the plan proposer uid
or Tim can request a step in this slice. It matches the step ID, canonical
params and resolved targets, requires all dependencies to have succeeded,
and rejects unknown or out-of-plan params. The only late-bound caller
parameter in the initial templates is the concrete PR number for a branch
selector; the gateway resolves deploy and restart params from the plan and
its outcomes. Nonmatching calls never fall through to a standalone mutation.

Accept the request asynchronously; under the target and shared policy locks,
at the actual start boundary recheck the approved window, effective digest,
§4 reject rules, current catalog and resolved targets, dependencies and
§12.3 evidence. A changed policy/template or target makes the plan `stale`.
A just-busy host or incomplete checks can leave the step `waiting` without a
claim. The audit writer commits the claim with the verification ID and an
attempt ordinal, then acknowledges; only then may the executor start. The
same `(plan_id, step_id, request_key)` and params return the existing request;
changed params under the same key are rejected. Permit at most one outstanding
request per step and serialize conflicting targets as in §6. A claim reserves
one budget slot until its outcome. Only proven `not_started` releases the slot:
for example, GitHub definitively refuses to merge (409 for a changed head or
base, or 405 for a non-mergeable PR), or the broker proves the job never ran.
A new request key can re-verify after such a refusal. `succeeded`, `failed`
(including a non-zero exit that may have left partial changes), and
`outcome_unknown` all spend the slot. Never claim twice for a request key or
automatically retry a started mutation, even if it reports failure (§9).

| Kind | Dispatch and outcome |
|---|---|
| `pr_merge` | Use the gateway's own repo-scoped GitHub App installation credential, with the equivalent of `gh pr merge <number> --repo <repo> --squash --match-head-commit <verified-head-sha>`; do not use `--admin` or enqueue a delayed auto-merge. The equivalent GitHub merge API must use `merge_method=squash` and the head `sha` precondition. Record the resulting squash SHA, never infer it from the PR head. Branch protection must continue to enforce required CI/review checks at GitHub's merge boundary. |
| `deploy` | Queue the root-owned `gw-deploy` via the §6.2 broker before the claim. Use the lowercase SHA-256 hex of canonical JSON `[plan_id, step_id, request_key]` as the stable broker request ID. The helper wraps operator-owned `khonliang-deploy --ref <sha>` for the registered repo under §6.2's fetch/build/import/activate isolation; never run repo-supplied code as root. At `authorize_start`, verify and commit the claim linking the broker ID to the new `execution_id`; acknowledge only after commit. Reconcile by broker ID and record the activated SHA and result against the execution. |
| `agent_restart` | In staging before cutover, call the bus lifecycle `POST /v1/install/{id}/restart` with the gateway's bus token through the protected interface, not an agent credential. Treat a transport error after dispatch as ambiguous, not a retry. At Phase 4 replace this interim path with the sole gateway/broker dispatch of §6.3 and §11 resolution 6; keep the installed-agent check and execution ID. |
| `shell_exec` | Verify, claim, then send `exec` with `expected_repo` and any pinned `head_sha`. The runner request ID is the lowercase SHA-256 hex of canonical JSON `[plan_id, step_id, request_key]`. The runner verifies the worktree and runs the exact argv as the operator account, without the Tier 1 sandbox. Map `workspace_invalid` and pre-send connection failure to `not_started`, ambiguous dispatch to `outcome_unknown`, and a completed result to `succeeded` only for exit code 0 (§13.4). Audit the exit code, duration and output-tail hash, not the output. |

Audit every verification and outcome against `plan_id`, `step_id` and, for
claims, `execution_id`, with filtered evidence and timestamps. On crash,
replay only the audit spool, never a mutation. Reconcile deploy/broker jobs
by durable request ID and `shell_exec` through the runner's read-only
`status` (§13.4). For merge, use GitHub's merged PR and exact commit/action
evidence; for lifecycle, use a terminal response or job record tied to this
request, not an observation that the agent is now running. If attribution
or completion cannot be proved, record `outcome_unknown`, block dependents
and new conflicting writes, and ask Tim to reconcile (§8–§9).

### 12.5 Plan decisions

Use §5 and §11 resolution 2: authenticate Tim's operator UID via CLI peer
credentials, or accept his authenticated Mattermost reply fetched directly
by the gateway from a recorded bot prompt. Bind each prompt root to the
exact `plan_id`, `window_no`, `plan_digest` and prompt purpose before it is
eligible to receive a decision. Show those fields and the window deadline
in the prompt. Issue a new plan prompt after renewal or narrowing if the
effective plan can still accept decisions, so Tim can revoke it in the
current window's thread. The writer verifies the binding, current
state and window eligibility. It atomically records the post outcome and,
if applied, the decision. Neither bus events nor bridge or omp-worker messages
authorize a plan. Persist Tim's authenticated decision with digest, window,
actor, channel and filtered note. Execution requires that record plus fresh
gateway evidence.

The complete Mattermost reply grammar is `approve | reject[: note] |
drop <step>[, <step>] | renew | revoke[: note]`. `drop` accepts a comma-separated
list of exact step IDs and maps to `narrow`; optional notes are filtered
before persistence. Only renewal prompts accept `renew`, and they accept
no other decision. Plan prompts accept the other replies only when the
plan is in a state that permits them. The gateway answers in-thread with
the result or a safe validation error once; it does not interpret reactions,
buttons or text outside the reply grammar as decisions. A rejected reply
such as an ineligible `drop deploy` is final for that post ID, even if the
plan later reaches a state that would accept the same command in a new post.

Tim may `approve`, `reject`, or `narrow` an undecided plan. Narrowing in the
first slice is removal of steps, not editing parameters: remove the selected
steps and their transitive dependents; preserve the complete remaining step
definitions and reject an empty result. The CLI previews the resulting digest
for Tim to confirm alongside the original digest. In chat the prompt lists
step IDs and explains that their dependents are also removed; Tim's `drop`
reply to the digest-bound prompt authorizes exactly that deterministic
reduction. In either channel, record both digests, atomically supersede the
original, create a new plan ID with the inherited window deadline, and
authorize only the narrower digest. No second confirmation is needed.
An approved plan cannot be edited in place. If a deploy is parked after exhausting
its drain budget, Tim may narrow it by dropping that deploy and its dependents.
Accept this only when no removed step has a claim and all retained steps
already succeeded. Link their existing outcomes through `narrowed_from` for
status and audit, and mark the narrowed plan completed without new requests
or execution budget; the original becomes superseded. A digest/window
mismatch, expired approval, or replay cannot grant authority; audit the
rejection without storing the raw reply. Reject decisions are terminal.
Only Tim can `revoke` a plan through the same trusted channels, targeting
the effective plan ID and digest and
the current window (even if it has expired). Serialize this terminal
decision with claims: discard unclaimed requests, invalidate pending
renewals and block all further claims and renewals. Do not interrupt
already claimed executions; track their outcomes.

### 12.6 Intermittent attention and renewal

Submission returns immediately with a plan ID and `pending_approval`. Park
only the next gated action and its dependent actions; implementation,
review and unrelated work can continue. The gateway bot posts the initial
plan prompt and subsequent state updates. It batches still-pending items
into one reminder digest (first due after 4 h, then daily by default;
operator-configurable), linking to the recorded prompts. State updates and
digests are not decision roots. Use persisted
per-window reminder scheduling and deduplication. Omit decided or expired
items from the approval reminder list; include deploy drain notices and their
attempt counts separately in the same digest. No worker turn, client
connection or dispatch slot is held waiting for Tim.

Expose renewal with one authenticated decision for an expired or expiring
window on unchanged, non-rejected, non-revoked, non-superseded work with steps still eligible to
execute. Allow early renewal if the deploy step has exhausted its drain
attempts. For plans only, this amends §11 resolution 5: after expiry Tim may
re-approve the same digest without requiring a new proposal. The standalone
proposal expiry rule is unchanged. The preview fixes a fresh absolute
expiry (default 48 h, never more than seven days from window
opening). For chat, the gateway bot posts a new renewal prompt showing the
plan ID, unchanged digest, new window and proposed deadline, and durably
binds its root to that window before accepting Tim's `renew` reply. A reply
to the original approval prompt or a digest does not renew the plan. Tim
can also confirm the same new window and deadline via the CLI.
The previous window remains in effect until the new approval commits (or
until it expires); switch authority atomically. A new window gets its own
drain allowance but never resets a claim, execution budget, dependency
outcome or old due reminder. Renewal
requires current policy and target bindings; stale content must be drafted
again. An action already dispatched is tracked to completion after expiry,
but no new claim may be taken on the expired window.

Recover canonical plans, decisions, windows, queued requests, claims,
recorded chat roots, consumed reply IDs, reminder deadlines and the outcome
spool from durable state. Poll the recorded threads on restart (§5).
Reconnect the coordinator using the plan ID, not the old process or a transient event.
Unclaimed work re-verifies after restart; claimed work only reconciles.

### 12.7 History, precedent and standing approvals

Record versioned templates, immutable plans, decisions with Tim's note,
every step verification and its evidence, execution claims and outcomes.
Precedent reads filtered summaries, never credentials or raw output. For a
draft, match prior proposals by template name and at least one shared repo
or tracker ref; rank by shared repo/ref count, then most recent decision,
then plan ID. Return exact-version flags, shared refs/repos, counts and
rates for approval, rejection and narrowing, step IDs most often removed
(including dependent removals), and per-kind failed/claimed and
unknown/claimed counts and rates. Decision denominators are distinct
submitted plans with a first Tim decision; don't count renewals, revocations,
pending plans, or a narrowed child as a second decision. Execution denominators are
claims, including `not_started` and in-flight claims; report those counts
separately and return null rates for a zero denominator. Use visible history
only (proposer uid or Tim), with aggregate or redacted evidence summaries
and no per-plan details outside that access rule.

For promotion, group by template version and an operator-defined typed
parameter pattern (exact matches on repos, target and agent allowlist, and
the approved PR branch namespace or PR number; tracker IDs and display text
are not execution selectors). After N distinct plans (default 5) matching
that pattern are approved by Tim unchanged and all their steps finish
successfully, with no failures or unresolved outcomes in the matching
history, suggest the bounded rule to Tim. Rejections and narrowing in that
history must be visible in the suggestion. Suggestions are not permissions.
A standing rule takes effect only when Tim enables it in root-owned gateway
policy. At submit, the gateway records a plan-scoped `standing` decision
for a matching plan with `actor=policy:<rule_id>` and the policy version,
bounded by the same window and execution limits. It never renews itself,
bypasses §4 or §12.3, or escapes audit.

Example standing rule for feature-branch PRs:

```yaml
standing_rules:
  - rule_id: benchmark-feature-delivery
    template: pr-delivery-deploy
    version: 1
    repos: [khonliang-benchmark]
    pr_selector: {repo: khonliang-benchmark, head_pattern: "feat/*"}
    deploy_target: {repo: khonliang-benchmark, host: tolltop-ai}
    agents: [benchmark-primary]
```

The rule matches `feat/*` PRs in `khonliang-benchmark`; the template binds
the base to `main`. The repo must be enrolled with `required_workflow_ids`,
`feat/` must be in `branch_namespaces`, `benchmark-primary` must be in
`agent_allowlist`, and `deploy_targets` must map `khonliang-benchmark` to
`tolltop-ai`. The gateway must still verify CI, independent review and
mergeability at merge execution, and verify each later step's own
conditions before it runs.

### Steward boundary

For `fr_khonliang-bus_ae4bf6b2`, verified decisions and authenticated answers
are already in place: [omp #44](https://github.com/tolldog/khonliang-omp/pull/44)
verifies Mattermost thread replies through the REST API, and the steward
learns only from verified answers. This does not make the bridge an
approval path for the gateway (§5).

- Root-owned gateway policy is the single source of standing rules. A plan
  from the steward or another agent only records a proposal. The steward
  never writes rules, and only Tim can enable one by editing policy.
- In Phase 4, put steward `set_mode` and feedback behind gateway authentication.
- Keep the steward at `max_mode: shadow` until the Phase 4 UID split:
  same-UID tampering and bus impersonation remain possible before it.

### 12.8 SQL, client API and coordinator integration

Operator-owned policy configures the Mattermost endpoint and identities:
```yaml
approvers:
  uids: [<tim-uid>]
  mattermost_user_id: "<tim-immutable-user-id>"
mattermost:
  url: "https://<mattermost-host>"
  bot_token_path: "<gateway-private-directory>/<bot-token-file>"
  channel_id: "<approval-channel-id>"
  bot_user_id: "<gateway-bot-user-id>"
```
The configured path names a file readable only by `khonliang-gw`, not an
inline credential. Use a verified HTTPS connection to the configured host
and confirm the bot credential identifies `bot_user_id` before polling or
posting. A missing or unusable configuration disables chat decisions, not
CLI approval.

Extend the §8 audit writer's SQLite schema; it alone writes these tables.
Times are UTC Unix seconds; canonical and filtered JSON follow §7 and
§12.2. Immutable rows and their relationships are checked in writer
transactions with foreign keys enabled.

```sql
CREATE TABLE audit_chain (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  entry_kind TEXT NOT NULL CHECK (entry_kind IN ('transition','plan_event','plan_template','chat_reply')),
  record_hash TEXT NOT NULL, prev_hash TEXT NOT NULL, hash TEXT NOT NULL
);
CREATE TABLE plan_templates (
  name TEXT NOT NULL, version INTEGER NOT NULL, digest TEXT NOT NULL,
  spec_json TEXT NOT NULL, loaded_at REAL NOT NULL,
  PRIMARY KEY (name, version)
);
CREATE TABLE plans (
  plan_id TEXT PRIMARY KEY, plan_digest TEXT NOT NULL,
  template_name TEXT NOT NULL, template_version INTEGER NOT NULL,
  policy_version TEXT NOT NULL, canonical_json TEXT NOT NULL,
  proposer_uid INTEGER NOT NULL, submit_key TEXT NOT NULL,
  created_at REAL NOT NULL, narrowed_from TEXT REFERENCES plans(plan_id),
  FOREIGN KEY (template_name, template_version) REFERENCES plan_templates(name, version),
  UNIQUE (proposer_uid, submit_key)
);
CREATE TABLE plan_steps (
  plan_id TEXT NOT NULL REFERENCES plans(plan_id), step_id TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('pr_merge','deploy','agent_restart','shell_exec')),
  max_executions INTEGER NOT NULL CHECK (max_executions > 0),
  PRIMARY KEY (plan_id, step_id)
);
CREATE TABLE plan_windows (
  plan_id TEXT NOT NULL REFERENCES plans(plan_id), window_no INTEGER NOT NULL,
  opened_at REAL NOT NULL, expires_at REAL NOT NULL,
  CHECK (expires_at > opened_at AND expires_at <= opened_at + 604800),
  PRIMARY KEY (plan_id, window_no)
);
CREATE TABLE plan_decisions (
  decision_id TEXT PRIMARY KEY, plan_id TEXT NOT NULL,
  window_no INTEGER NOT NULL, plan_digest TEXT NOT NULL, at REAL NOT NULL,
  decision TEXT NOT NULL CHECK (decision IN ('approve','reject','narrow','renew','standing','revoke')),
  actor TEXT NOT NULL, channel TEXT NOT NULL, note TEXT NOT NULL DEFAULT '',
  effective_plan_id TEXT REFERENCES plans(plan_id), effective_digest TEXT,
  FOREIGN KEY (plan_id, window_no) REFERENCES plan_windows(plan_id, window_no)
);
CREATE UNIQUE INDEX plan_window_decision ON plan_decisions(plan_id, window_no)
  WHERE decision NOT IN ('revoke','narrow');
CREATE UNIQUE INDEX plan_revocation ON plan_decisions(plan_id)
  WHERE decision = 'revoke';
CREATE UNIQUE INDEX plan_supersession ON plan_decisions(plan_id)
  WHERE decision = 'narrow';
CREATE TABLE chat_prompts (
  root_post_id TEXT PRIMARY KEY,
  channel_id TEXT NOT NULL, bot_user_id TEXT NOT NULL, root_created_at REAL NOT NULL,
  purpose TEXT NOT NULL CHECK (purpose IN ('proposal','plan','renewal')),
  proposal_id TEXT REFERENCES proposals(proposal_id),
  plan_id TEXT, window_no INTEGER, digest TEXT NOT NULL,
  FOREIGN KEY (plan_id, window_no) REFERENCES plan_windows(plan_id, window_no),
  CHECK ((purpose = 'proposal' AND proposal_id IS NOT NULL AND plan_id IS NULL AND window_no IS NULL)
      OR (purpose IN ('plan','renewal') AND proposal_id IS NULL AND plan_id IS NOT NULL AND window_no IS NOT NULL))
);
CREATE TABLE consumed_chat_posts (
  post_id TEXT PRIMARY KEY,
  root_post_id TEXT NOT NULL REFERENCES chat_prompts(root_post_id),
  author_user_id TEXT NOT NULL, post_created_at REAL NOT NULL, consumed_at REAL NOT NULL,
  outcome TEXT NOT NULL,
  audit_seq INTEGER NOT NULL UNIQUE REFERENCES audit_chain(seq),
  plan_decision_id TEXT UNIQUE REFERENCES plan_decisions(decision_id),
  proposal_transition_seq INTEGER UNIQUE REFERENCES transitions(seq),
  CHECK ((outcome = 'applied' AND
          ((plan_decision_id IS NULL) <> (proposal_transition_seq IS NULL)))
      OR (substr(outcome, 1, 9) = 'rejected:' AND length(outcome) > 9 AND
          plan_decision_id IS NULL AND proposal_transition_seq IS NULL))
);
CREATE TABLE chat_reply_responses (
  post_id TEXT PRIMARY KEY REFERENCES consumed_chat_posts(post_id),
  state TEXT NOT NULL CHECK (state IN ('pending','sending','sent','outcome_unknown')),
  response_post_id TEXT UNIQUE
);
CREATE TABLE plan_step_requests (
  plan_id TEXT NOT NULL, step_id TEXT NOT NULL, request_key TEXT NOT NULL,
  requester_uid INTEGER NOT NULL, requested_at REAL NOT NULL, params_json TEXT NOT NULL,
  PRIMARY KEY (plan_id, step_id, request_key),
  FOREIGN KEY (plan_id, step_id) REFERENCES plan_steps(plan_id, step_id)
);
CREATE TABLE plan_step_verifications (
  verification_id TEXT PRIMARY KEY, plan_id TEXT NOT NULL, step_id TEXT NOT NULL,
  request_key TEXT NOT NULL, at REAL NOT NULL,
  result TEXT NOT NULL CHECK (result IN ('pass','waiting','denied')),
  evidence_json TEXT NOT NULL,
  FOREIGN KEY (plan_id, step_id, request_key)
    REFERENCES plan_step_requests(plan_id, step_id, request_key)
);
CREATE TABLE plan_executions (
  execution_id TEXT PRIMARY KEY, plan_id TEXT NOT NULL, step_id TEXT NOT NULL,
  request_key TEXT NOT NULL, ordinal INTEGER NOT NULL CHECK (ordinal > 0),
  claimed_at REAL NOT NULL, decision_id TEXT NOT NULL REFERENCES plan_decisions(decision_id),
  verification_id TEXT NOT NULL UNIQUE REFERENCES plan_step_verifications(verification_id),
  broker_request_id TEXT UNIQUE,              -- set for a broker job at claim
  FOREIGN KEY (plan_id, step_id, request_key)
    REFERENCES plan_step_requests(plan_id, step_id, request_key),
  UNIQUE (plan_id, step_id, request_key), UNIQUE (plan_id, step_id, ordinal)
);
CREATE TABLE plan_execution_outcomes (
  execution_id TEXT PRIMARY KEY REFERENCES plan_executions(execution_id),
  at REAL NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('succeeded','failed','not_started','outcome_unknown')),
  result_json TEXT NOT NULL
);
CREATE TABLE plan_events (
  seq INTEGER PRIMARY KEY REFERENCES audit_chain(seq),
  plan_id TEXT NOT NULL REFERENCES plans(plan_id),
  step_id TEXT, at REAL NOT NULL, event TEXT NOT NULL, actor TEXT NOT NULL,
  detail_json TEXT NOT NULL,
  FOREIGN KEY (plan_id, step_id) REFERENCES plan_steps(plan_id, step_id)
);
```

`audit_chain` is the single sequence allocator and hash chain for §8 and
plans. Allocate a global `seq` in the same writer transaction as each
proposal transition, catalog registration, plan event or processed chat reply. Write the
corresponding `transitions.seq` or `plan_events.seq` explicitly from that
allocation. Canonicalize the typed audit record and hash it into `record_hash`;
plan events include hashes of all immutable rows they record in `detail_json`.
Compute each new chain hash as SHA-256 of canonical JSON
`[seq, entry_kind, record_hash, prev_hash]`, where `prev_hash` is the previous
global entry's hash (64 zeroes at genesis). New proposal transitions mirror
the global entry's `prev_hash` and `hash` in their existing columns. If
legacy proposal transitions already exist, backfill their existing global
sequence and chain hashes unchanged, retain their legacy verification
format through the migration's last legacy sequence, and append with the
new format from the next sequence. Anchor only the global head (instance ID,
latest `audit_chain.seq`, hash) at all §8 and §11 resolution 10 destinations.

Append a plan event in the same transaction as each submission, decision,
verification, claim, outcome or reminder scheduling change. Store queryable
current state as a projection of events, never as the only record. The
writer checks digest and window matches (including the effective digest for
a narrowed decision), that the verification belongs to the same request and
passed, that policy and window are current and the plan has not been revoked,
and that successful dependencies belong to this plan. Before committing a
claim, require the sum of spent slots and unresolved claim reservations to
be below `max_executions`; attempt ordinals count every claim for audit and
are never reclaimed.
Register a prompt only after Mattermost returns its bot-authored root post ID;
an unrecorded root cannot authorize anything. The writer checks that the
prompt's digest matches the immutable proposal or plan row, and that the
reply and any resulting decision belong to the exact target and purpose.
For each processed reply to an eligible root with Tim's API user ID,
insert into `consumed_chat_posts` with a `chat_reply` audit-chain entry and a pending
response in one writer transaction. For `applied`, also commit the plan
decision or proposal transition in that transaction; use
`mattermost:<tim-user-id>/<post_id>` for its actor. Otherwise record
`rejected:<rule>` using a stable rejection rule ID, without a decision or
raw reply text. Existing post IDs are skipped without revalidation regardless
of outcome. The response worker claims the pending response before posting
and uses the reply's post ID as a correlation value in the gateway bot's
response metadata. On restart, reconcile an ambiguous send from the bot's
thread posts; retry only with proof it was not posted. Never send a second
notice for a recorded response. Window opening, supersession and reminder
deduplication are durable. At submit, reuse a
`submit_key` only for the same proposer and digest; a mismatch is an error.

CLI commands are under `khonliang-gateway`; JSON bodies are supplied through
stdin with `--json -`. MCP uses the same request/response fields and connects
as the caller to the gateway UDS.

| CLI | MCP tool | Input → output |
|---|---|---|
| `plan templates` | `plan_templates` | `{}` → active template names, versions, digests, slot schemas and step definitions |
| `plan draft --json -` | `plan_draft` | `{template, template_version, slots, title, direction_summary}` → normalized canonical content, `plan_digest`, validation diagnostics or error; no authority or execution |
| `plan submit --json -` | `plan_submit` | `{draft, plan_digest, submit_key}` → `{plan_id, plan_digest, state, expires_at}`; independently instantiate and reject a stale digest |
| `plan status <plan_id>` | `plan_status` | `{plan_id}` → plan ID, digest, current window/deadline, decision, plan/step states, request and execution IDs, filtered evidence/outcomes, any unexpired filtered `shell_exec` output tail (§13.4), and effective plan ID if narrowed; proposer uid or Tim only |
| `plan execute <plan_id> <step_id> --json -` | `plan_execute_step` | `{plan_id, step_id, params, request_key}` → `{plan_id, step_id, request_key, state, execution_id?}`; async, no fallback |
| `plan precedent --json -` | `plan_precedent` | `{draft, limit?, cursor?}` (default 10, max 50/page) → ranked visible matches, next cursor, counts/rates over the full visible match set, removed steps and any visible promotion suggestion |

Operator-only `plan decide <plan_id> <window_no> <plan_digest>
<approve|reject|narrow|renew|revoke> --json -` takes `note` and, for narrowing,
`drop_steps` and `effective_digest`; for renewal, it confirms the proposed
window and `expires_at`. `plan preview <plan_id> <narrow|renew> --json -`
prepares that digest or new window for the operator to confirm. The gateway
also accepts decisions fetched directly from Mattermost (§5, §12.5); neither
a bridge socket nor an MCP decision tool is provided.

Publish only `{plan_id, step_id?, kind, state}` on `gateway.events` and
`gateway.plan.<plan_id>` after audit commits. Plan states include
`pending_approval`, `approved`, `rejected`, `revoked`, `superseded`,
`expired`, `stale`, and `completed`; step states include `pending`, `waiting`,
`executing` and the outcome states above. `completed` requires at least one
successful execution for each retained step. Events carry no params,
evidence, notes, digests or chat post IDs; they are wakeups, never authority.

The omp coordinator drafts from FR/milestone direction, checks precedent
before choosing scope, submits once per digest, and stores the plan/step IDs
with its work record. It keeps working on implementation, independent
review and unrelated tasks. On a bus wakeup or periodic reconciliation it
reads status, follows the effective plan ID for a narrowed decision, and
requests ready steps using stable request keys. Missing events are harmless.
Dependency successes come from the gateway, not agent messages.

Agents use the developer MCP Tier 0 tools for operations that never execute
repo code and Tier 1 tools for supported checks. For any other command,
request a plan with a `shell_exec` step and wait for the gateway to authorize
it. Never SSH to run it, or fall back to a shell if a tool or the gateway is
unavailable (§13).

### 12.9 First slice and enforcement

Implement this first slice in `tolldog/khonliang-gateway` (§11 resolution 1):
catalog, plans, decision channels, audit, and `pr_merge`, `deploy` and
`agent_restart`. Use GitHub Actions results as the merge evidence; local
worker checks do not satisfy the gateway. Exercise this workflow in staging
before it is binding. The §10 Phase 4 cutover and §11 resolution 6 must
revoke agent sudo/direct deploy paths and write access to policy, helpers,
units and launch specs, separate runtime identities/state, and remove bus
lifecycle mutators from both TCP and UDS in favor of broker dispatch.

Before enrolling a repo in `pr_merge` plans, require at least one GitHub
Actions workflow configured as required for merges to `main` and pin its
workflow ID in operator policy. For enrolled repos, protect `main` so only
the gateway GitHub App can merge, require CI and review without granting the
App a bypass, and remove merge permissions from agent credentials and
alternative automation. The private repos have no branch protection today,
so the gateway's merge gate is advisory until the Phase 4 GitHub rulesets
enforce it.
Keep operator break-glass changes outside the agent path and audit them
as §1 operator changes. Cutover acceptance additionally checks that an
agent cannot directly merge, deploy or restart a managed agent; that an
out-of-plan or unverified request does not mutate; and that a matching
approved request produces one side effect and a linked verification,
claim and outcome even when the client retries.

## 13. Command execution tiers

On tolltop-ai, replace agent-facing shell-level MCP access with three
independently enabled tiers. Existing tools stay enabled until the
replacement ships; their presence is not part of the final security
boundary. Tiers 0 and 1 do not require the gateway. Tier 2 is a gateway
plan step and can be enabled or disabled independently of the other tiers.

| Tier | What runs | Authorization |
|---|---|---|
| 0 | Canned developer MCP commands that never execute repo-controlled code | Always allowed when enabled; no approval |
| 1 | Canned checks that execute repo code, including `pytest`, `act-pretest` and `run_tests` | No approval; run through the configured check backend |
| 2 | Other commands as explicit argv, through `shell_exec` | Plan-only: approval of the exact gateway plan step; intentionally unsandboxed |

### 13.1 Threat model and backend choice

A fixed command name does not make a check safe. `pytest` imports test
modules and `conftest.py`; `act-pretest` runs workflow steps; and `run_tests`
runs repo tests. An agent with `workspace_write` can change those inputs
before invoking the check. Treat Tier 1 as execution of arbitrary code from
the selected workspace, even when no free-form flags are allowed.

Tier 0 tools use operator-configured trusted absolute executable paths
outside the workspace, never `.venv/bin` or `{workspace_python}`. They
must not invoke project hooks, imports or executables. Invoke trusted
Python tools with `python -I` so the working directory, user site and
`PYTHON*` environment cannot redirect imports into repo-controlled code.
A tool that intentionally loads project code belongs in Tier 1, regardless
of how its entry point is invoked.

Before every Tier 0 Git invocation, validate the worktree's `.git` file
and require its resolved `commondir` to equal `<source_root>/<repo>/.git`
for the enrolled repo. Run the configured Git executable with
`GIT_CONFIG_NOSYSTEM=1`, `GIT_PAGER=cat`, `-c core.fsmonitor=false`,
`-c core.hooksPath=/dev/null` and `-c safe.bareRepository=explicit`.
Use `--no-ext-diff` and `--no-textconv` where applicable.

| Tier 1 backend | What is isolated | What is not |
|---|---|---|
| `systemd` | Hides host processes and masks filesystem socket paths covered by the namespace or discovery rules, limits filesystem writes and resources, and uses a private network namespace unless the check opts into outbound networking. With outbound networking, IP access to host and private destinations is still denied. | Runs as the same uid as the agent and relies on systemd namespacing, not a separate Unix identity. Network-enabled checks can reach host abstract Unix sockets and exfiltrate workspace contents. See §13.3 for limits of filesystem socket discovery. |
| `none` | Scrubbed environment and timeout only | Runs the canned argv directly as the calling user; no filesystem, process, network or resource isolation. Log a clear one-time warning that Tier 1 is not isolated. |

Choose `check_backend: systemd` or `check_backend: none` explicitly.
If `check_backend` is unset, disable Tier 1 and return a clear error
naming the key. On tolltop-ai, configure `check_backend: systemd` and its
`sandbox_socket`. A missing or unreachable socket is an error, not a
reason to downgrade to `none`. Keep the backend interface small: it runs
the validated canned command and returns its result. The
sandbox is for Tier 1 only: Tier 2 has the shared `khonliang` account's host
access until the Phase 4 identity split (§11 resolution 9). Approval cannot
make that execution safe or give same-uid agents distinct attribution.

### 13.2 Runner and catalog

The `systemd` backend uses the root-owned `khonliang-gateway sandbox` daemon
(`khonliang_gateway/sandbox/`) under
`deploy/systemd/khonliang-sandbox.service`. On tolltop-ai it runs as root and
listens at `/run/khonliang-sandbox/runner.sock`. The directory is
`root:khonliang` mode `0750`, and the socket is group `khonliang` mode `0660`.
Give the gateway service account permission to connect without changing
its uid. Socket permissions are not authorization: the daemon checks
`SO_PEERCRED`, allowing uid `khonliang` to use `run` only and uid
`khonliang-gw` to use `exec` and the read-only `status` operation only.
It drops all other peers and peer/operation combinations.

Paths, executables, users, groups, peer uids, tier switches and backend
selection are operator configuration. The paths and identities here
document the tolltop-ai defaults, not constants required on other hosts.
The root-owned check catalog defaults to `/etc/khonliang-sandbox/checks.yaml`
(example: `deploy/sandbox-checks.example.yaml`). Each named entry defines an
argv template, an argument schema, `timeout_s`, `memory_max`, `cpu_quota`,
`tasks_max` and a `network` boolean. Callers cannot change those settings or
supply free-form args:

- `pytest`: paths resolving inside the workspace, `-k <expr>` with an
  expression not beginning with `-`, and `-x`.
- `act-pretest`: `-j <job>`, where the job matches `[A-Za-z0-9_-]+`;
  defaults to `-j test`.

A `run` workspace must resolve beneath the configured workspace root
(default `/opt/khonliang/workspaces`), be owned by `khonliang`, and be a Git
worktree with a `.git` **file**, not a `.git` directory. The developer MCP
`run_tests` tool accepts an optional `workspace` argument; otherwise it
uses `project.repo`. In sandbox mode, if `workspace` is omitted and
`project.repo` is not a linked worktree, `run_tests` errors instead of
running against the source checkout.

Send one JSON line per request. `run` takes a canned check and bounded
arguments; `exec` takes the approved command, working directory and
enrolled repo ID as `expected_repo`, plus `head_sha` when pinned. `status`
takes only the request ID:

```json
{"op":"run","request_id":"run-1","check":"pytest","workspace":"/opt/khonliang/workspaces/example/topic","args":["tests","-x"]}
{"op":"exec","request_id":"exec-1","argv":["/usr/bin/printf","%s\n","example"],"cwd":"/opt/khonliang/workspaces/example/topic","timeout_s":30,"expected_repo":"example"}
{"op":"status","request_id":"exec-1"}
```

The `run` and `exec` responses have `request_id`, `exit_code` (integer or
null), `timed_out` (boolean), `duration_s` (seconds, float), `output_tail`
(string, at most 20,000 characters), and `error` (string or null). The runner
captures output with a bounded tail, kills the unit on timeout, and reports
`timed_out`.

`khonliang_gateway/sandbox/client.py` provides `SandboxClient(socket_path)`
with async `run(*, request_id, check, workspace, args)`,
`exec(*, request_id, argv, cwd, timeout_s, expected_repo, head_sha=None)`,
and `status(*, request_id)`. The read-only `status` response contains the
request ID and a state of `running`, `unknown`, `done`,
`workspace_invalid` or `absent`, with the stored result when available.
A connection failure before sending raises `SandboxNotStarted`.
Losing the reply after sending raises `SandboxOutcomeUnknown`, not a
signal to retry the command.

### 13.3 Tier 1 systemd confinement

Launch each check as a transient unit with
`systemd-run --wait --pipe --collect --quiet` (or its D-Bus equivalent).
On tolltop-ai, AppArmor restricts unprivileged user namespaces, so the root
runner asks systemd to establish the isolation. The runner owns the unit
settings; the check itself never runs as root. Do not weaken these defaults
to accommodate a check.

| Setting | Purpose |
|---|---|
| `User=khonliang`, `WorkingDirectory=<workspace>`, `NoNewPrivileges=yes`, empty `CapabilityBoundingSet=` | Start in the validated worktree as an unprivileged identity, without capabilities or privilege gain on exec. |
| `PrivatePIDs=yes`, `ProtectProc=invisible` | Keep host processes out of the check's PID and `/proc` view, including other processes using the same uid. |
| `PrivateTmp=yes`, `ProtectSystem=strict`, `ProtectHome=tmpfs` | Give the check private scratch space, make the system read-only, and hide real home directories and their credentials. |
| `TemporaryFileSystem=/opt/khonliang:ro`, `BindPaths=<workspace>`, `BindReadOnlyPaths=<workspace>/.git` | Hide sibling workspaces and the source repo's gitdir; make only the selected worktree writable outside private scratch space. The read-only `.git` file prevents the check from repointing the worktree at another gitdir. |
| `InaccessiblePaths` for gateway and sandbox policy, gateway/broker state, `/var/snap`, and discovered host socket files; hide `/run` with `InaccessiblePaths` or a read-only tmpfs | Mask known host filesystem socket paths, not all possible socket paths. `PrivateTmp` and the `/opt/khonliang` tmpfs also mask host paths. The runner adds socket files it discovers at startup and on SIGHUP to `InaccessiblePaths`. |
| Both network modes: `RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6` | Allow Unix and IP sockets; block netlink. |
| `network: false`: `PrivateNetwork=yes`, no `IPAddressDeny` | Give the check private loopback and an isolated abstract Unix socket namespace, with no host interfaces or outbound IP access. |
| `network: true`: `IPAddressDeny=localhost` plus configurable `deny_networks` and host interface addresses | Permit outbound network while denying host loopback and interface addresses. Denied ranges also include RFC1918 (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), `100.64.0.0/10`, `fc00::/7`, link-local, multicast, and `::ffff:0:0/96` (IPv4-mapped IPv6 addresses). Bind the operator-configured `sandbox_resolv_conf` read-only over `/etc/resolv.conf`. |
| `MemoryMax`, `CPUQuota`, `TasksMax`, `RuntimeMaxSec=timeout_s` | Bound memory, CPU, tasks and runtime for the unit and its children. `TasksMax` counts processes and threads; example limits are 1,024 for `pytest`, 2,048 for `act-pretest`, and 512 for `venv_setup`. |
| Only `PATH`, `HOME`, `LANG`, `TMPDIR` in the configured command environment; use a private `HOME` such as `/tmp/home` | Do not inherit credentials or agent settings; give tools writable home and temporary directories without exposing the account's real home. |

Loopback denial alone does not protect services bound to host interfaces:
on tolltop-ai the bus listens on `0.0.0.0:8788`, Mattermost on `*:8065`,
and Ollama on `*:11434`. Enforcing §6.3's bus authorization boundary would
remove the unauthenticated restart route's dependence on sandbox network
denials, but not the need to isolate the other services. A `network: true`
check refuses to start unless `sandbox_resolv_conf` is configured. The file
must list resolvers outside `deny_networks`, such as public resolvers, that
are reachable under the sandbox's deny policy.

In both modes, socket discovery is limited to `socket_scan_roots` and
stays on one filesystem per root; it excludes `/var/tmp` and the configured
`masked_root`. If discovery hits the 4,096-socket cap, checks refuse to
start with `socket_scan_incomplete`. Socket files created after discovery
may be reachable until the runner rescans on SIGHUP. The rescan updates
subsequent units, not those already running.

A `network: true` check shares the host network namespace, so it can reach
host abstract Unix sockets. Tests that need to bind and use loopback fail
with `network: true`. If they need dependencies from the internet, run
`venv_setup` first, then run `pytest` with `network: false` to use the
private loopback.

For the tolltop-ai `act-pretest` check, the read-only toolchain includes
`/usr/local/bin/act`, `/usr/local/bin/act-pretest`, the cache seed at
`/opt/act-toolcache` and its symlink targets in `/opt/act-python`, and Node
in `/opt/act-node`. The check can copy the seed to
`$HOME/.cache/act-toolcache` inside its private home. Enable outbound network
for this catalog entry if it needs pip downloads; this does not allow
loopback.

### 13.4 Tier 2: the `shell_exec` plan step

Tier 2 is plan-only: no standalone proposal or direct MCP command dispatch.
A v1 `shell_exec` plan has exactly one `shell_exec` step with
`max_executions: 1` (§12.1).

Params are `repo` (enrolled repo), `workspace` (absolute path beneath the
configured workspace root), `argv` (1–64 strings, each at most 4,096 bytes,
no NUL), `timeout_s` (integer, 1–3,600), and optional `head_sha` (§12.1).
`argv[0]` names an absolute executable or a command found on the fixed
`PATH` set by runner configuration; the caller cannot supply a `PATH`.
There is no implicit shell. The canonical plan digest binds the exact argv
in order, the cwd path and the other params (§12.2), **not the contents of
the workspace**. A template prefix constrains which commands can be drafted;
the entire argv still has to match the approved plan exactly.

At dispatch the gateway checks the workspace path lexically, revalidates
argv, repo enrollment and timeout, and verifies authority for the
approved plan and its current window (§12.3–§12.4). It has no read access to
worktree metadata. There is no CI or review evidence requirement. Verify,
commit the execution claim, then call `SandboxClient.exec` with the lowercase
SHA-256 hex of canonical JSON `[plan_id, step_id, request_key]` as the request
ID, the exact argv, cwd and timeout, the enrolled repo ID as `expected_repo`,
and the optional `head_sha`. The runner accepts `exec` only from the gateway uid.

Before starting the command, the root runner requires `cwd` to resolve
beneath the configured workspace root and be a linked Git worktree whose
resolved `commondir` equals `<source_root>/<expected_repo>/.git` under the
configured source root (default `/opt/khonliang/src`). The root runner never
runs Git as root. If `head_sha` is set, it checks that `HEAD` equals that SHA
and the worktree is clean in a short-lived transient unit as the exec user
(`khonliang` on tolltop-ai), with the Tier 0 Git hardening (§13.1). Any Git
filters invoked by the check run with the same privileges as the approved
Tier 2 command, not with additional privilege. That check does not freeze
the worktree. If verification fails, the runner returns
`error: "workspace_invalid"` without starting the command unit.

Run `exec` unsandboxed as `User=khonliang` on tolltop-ai, not as root or
`khonliang-gw`. The transient unit sets `RuntimeMaxSec` and
`NoNewPrivileges=yes` and kills its cgroup on timeout. It does not apply
the Tier 1 filesystem, process or network isolation: the purpose of Tier 2
is to permit approved access beyond that sandbox.

Before starting a command, durably record its request ID and a hash of its
canonical execution payload in root-owned runner state
(`/var/lib/khonliang-sandbox/exec.sqlite3` by default). A repeat with the
same payload returns the stored state or result and never runs again. A
different payload under the same ID is rejected with
`error: "request_params_changed"`. A runner crash mid-run leaves the request
`unknown`; it is never rerun.

Persist a send-attempt marker before sending `exec`. After a crash, the
gateway reconciles using the read-only `status` operation. Track `running`
without resending, map `done` using the stored exit result, map
`workspace_invalid` to `not_started`, and map `unknown` to `outcome_unknown`.
Dispatch the existing claim only if `status` returns `absent`, durable
gateway state proves the claim's send was never attempted, and the plan
still authorizes the start. If the runner reports `absent` but the gateway
cannot prove no send was attempted, record `outcome_unknown`. Never use a
new request ID to retry an ambiguous execution.

| Runner/client outcome | Gateway result |
|---|---|
| `SandboxNotStarted` (connect failure before sending) | `not_started` |
| Runner returns `workspace_invalid` (worktree verification failed before start) | `not_started` |
| `SandboxOutcomeUnknown` (reply lost after sending), or a durable `unknown` result | `outcome_unknown` |
| Terminal response with `exit_code=0` | `succeeded` |
| Other terminal response, including timeout | `failed` |

Audit the exit code, duration and SHA-256 of the output tail, never the
output itself. Keep the tail in gateway-private state for seven days,
then expire it. The only output route is `plan_status` for the plan's
proposer uid or approver, through the §7 egress filter. Do not include
output in notifications, bus events, precedent, or the execution
response.
