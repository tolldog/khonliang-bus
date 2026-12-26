# Proposal: approval gateway for prod actions, with secret-output filtering

Status: **design proposal, not implemented.** FR: `fr_khonliang-bus_59d80d86`.
Inspiration: Nanse's connector approvals, folder scoping, blocked secret files
and rejected destructive commands (researcher entries `85f7e882c3077bb9`,
`f17d4b6fcde9c8d6`).

Paths below are written as placeholders (`<fleet-root>`, `<prod-env-dir>`,
`<gateway-state-dir>`). Concrete prod paths get pinned in the Phase 1 config.
This design did not read any prod file, journal or secret.

## 1. Problem

Agents change prod directly: config edits through ad-hoc scripts, service
restarts, `khonliang-deploy` runs, `sudo` file moves. Nothing records who
proposed a change, who allowed it, or what it did. Output from prod hosts goes
back to agents unfiltered: on 2026-12-22 an agent read the journal with
`journalctl`, the output contained the TabbyAPI API and admin keys (TabbyAPI
logs them at startup), and the keys had to be rotated.

Goals:

1. Every prod action is a **proposal** (structured params or a diff, plus a
   reason). Policy decides whether it is auto-approved, needs a human, or is
   rejected. Only the gateway executes it, and the gateway records the result.
2. Everything returned to an agent from a prod host is **redacted**, and reads
   of secret files are **blocked**.
3. An **audit log** records proposals, decisions, approvers and outcomes.

Non-goals: replacing `khonliang-deploy` or the bus supervisor (the gateway
calls them); a general sandbox for agent shells (the gateway is the only
privileged path; it does not police what agents run as themselves).

Acceptance (from the FR): a config edit proposed by an agent is applied only
after approval and is logged; reading the TabbyAPI journal through the gateway
shows the keys redacted.

## 2. Architecture overview

```
agent (omp / fleet agent)
   │  MCP: gateway_propose / gateway_status / gateway_read
   ▼
khonliang-bus  ── thin proxy skills, no privileges, adds caller label ─────┐
                                                                          │ UDS, SO_PEERCRED
                                                                          ▼
                          khonliang-gateway  (own process, own Unix user)
                          ├─ policy engine (rules per action kind)
                          ├─ approval broker ──► notify-bridge / omp-worker (human)
                          ├─ executor (allowlisted operations only)
                          ├─ output filter (redact + blocked paths)
                          └─ audit store (append-only SQLite)
```

The gateway is a **separate process** with its own systemd unit and Unix user,
not a module inside the bus server. The bus binds `0.0.0.0` with no auth
(see `--provenance-disclose-full` in `bus/__main__.py`), so the bus must never
hold prod privileges or accept approvals. The bus only exposes proposer-side
skills and forwards to the gateway's Unix socket. Code can live in this repo
(`bus/gateway/`, its own entry point) or in a new repo; see open questions.

## 3. Action kinds and proposal format

Actions are **typed operations, not free shell**. Typed params let the policy
engine reason about the target, and let the executor run a fixed argv instead
of parsing shell.

| kind | params | executes | dry-run |
|---|---|---|---|
| `read` | `source`: `journal` {`unit`, `since`, `lines`} \| `file` {`path`} \| `agent_log` {`agent_id`, `lines`} | `journalctl -u <unit> …` / file read / bus agent log | n/a (read-only) |
| `deploy` | `repo`, `ref` (commit SHA), `target`, `dry_run` | `khonliang-deploy <repo> <ref> [--dry-run]` | yes |
| `agent_restart` | `agent_id`, `op` (`restart`\|`stop`\|`start`) | bus `restart_agent` / `stop_agent` / `start_agent` | no |
| `config_edit` | `path` (under an allowlisted config root), `base_sha256`, `diff` (unified) | atomic write of the patched file, backup kept | yes (patch check only) |
| `residency_policy_edit` | same as `config_edit`, path fixed to the residency-policy file | same | yes |
| `systemd` | `unit` (must match `khonliang-*`), `op` (`start`\|`stop`\|`restart`\|`reload`\|`enable`\|`disable`\|`daemon-reload`), or `unit_diff` for unit-file edits | `systemctl <op> <unit>` | `systemctl cat`/`status` only |
| `db_reset` | `db` (registered DB name), `operation` (named catalog entry, e.g. `reset_failed_entries`), `args` | parameterized SQL from the catalog, in a transaction, after a backup | yes (`SELECT count(*)` of affected rows) |
| `command` | `argv`, `cwd` | exact argv, no shell | no |

`command` is the escape hatch for anything not covered yet. It always needs a
human, and the reject rules apply to it. Each `command` approval is a sign that
a typed kind is missing.

Proposal envelope (JSON, submitted through `gateway_propose`):

```json
{
  "kind": "config_edit",
  "params": {
    "path": "<fleet-root>/config/bus.yaml",
    "base_sha256": "…",
    "diff": "--- a/bus.yaml\n+++ b/bus.yaml\n@@ …"
  },
  "reason": "Raise lazy_launch_timeout_s to 60; cold reviewer launches time out (bug_…).",
  "refs": ["fr_khonliang-bus_59d80d86"],
  "dry_run": false,
  "idempotency_key": "omp-1234:cfg-lazy-timeout"
}
```

The gateway adds the fields below. The proposer cannot set them.

- `proposal_id` (ULID), `created_at`, `expires_at`.
- `proposer`: peer uid/pid from `SO_PEERCRED` on the gateway socket, plus the
  bus-reported caller (agent id / omp session id / worker pid). The bus-reported
  value is informational only. The uid is authoritative.
- `payload_sha256`: hash of the canonical JSON of `kind` + `params`. An approval
  is bound to this hash, so the approved payload is exactly the executed payload.
- `decision`: rule id and outcome from the policy engine.

## 4. Policy: rules per action kind

A policy file (YAML) is owned by the gateway user, mode `0640`, and not
writable by any agent user. The gateway reloads it on SIGHUP. Rule changes are
made by Tim by hand. They are **not** a `config_edit` target, because agents
must not be able to propose their way out of the policy.

Evaluation order: **reject → auto-approve → require-human**. The first match
wins. An unknown kind is rejected. Anything not matched by a rule needs a
human.

```yaml
reject:
  - id: secret-paths            # any read/edit/command arg resolving into a secret path (§7.1)
    match: {any_path_in: secret_paths}
  - id: destructive-commands
    kind: command
    match:
      argv0_in: [rm, dd, mkfs, shred, wipefs, truncate, chmod, chown, mv, sudo, su, curl, wget]
  - id: shell-interpreters      # no `bash -c` smuggling
    kind: command
    match: {argv0_in: [sh, bash, zsh, python, python3, perl, node]}
  - id: db-raw-sql
    kind: db_reset
    match: {operation_not_in_catalog: true}
  - id: systemd-non-khonliang
    kind: systemd
    match: {unit_not_matching: "khonliang-*"}
  - id: deploy-unmerged
    kind: deploy
    match: {ref_not_on: origin/main}

auto_approve:
  - id: reads
    kind: read                  # still filtered (§7)
  - id: dry-runs
    match: {dry_run: true}
  - id: systemd-status
    kind: systemd
    match: {op_in: [status, cat]}

require_human:
  - id: default
    match: {}                   # everything else
```

Notes:

- `read` can be auto-approved only because the output filter and the
  blocked-path check run on every read. If either is unavailable, reads fail
  closed (§9).
- `agent_restart` is a candidate for auto-approval of **non-core** agents in a
  later phase (see open questions). Phase 2 keeps it human-gated.
- Paths are checked after `realpath()`, so symlinks and `..` cannot escape the
  config root or reach a secret path.
- The `argv0_in` deny list is a backstop, not the boundary: `command` already
  needs a human, and the executor never runs a shell.

## 5. Approval channel

The human side reuses what already reaches Tim:

- **Notify**: on `pending_approval`, the gateway sends one message through
  notify-bridge with the proposal id, kind, target, reason, a diff summary
  (capped, after redaction) and the expiry. The full payload stays in the
  gateway and can be read through `gateway_status`.
- **Ask**: when the proposal comes from an omp session, the gateway also
  registers it as an omp-worker question with options `approve` / `reject`, so
  it appears in the same queue as other `ask` prompts.

**Trust boundary.** An approval counts only if it reaches the gateway through
a path agents cannot use. Agents can call the omp-worker `answer` tool and the
bus without auth, so an answer arriving through those is a **hint**, not an
approval. Two accepted paths:

1. **Local CLI**: `khonliang-gateway approve <proposal_id> <payload_sha256>`,
   run by Tim's own Unix user. The gateway checks the `SO_PEERCRED` uid against
   an `approvers` allowlist in the policy file. Agent uids (`omp`, `khonliang`)
   are never approvers.
2. **Notify-bridge inbound reply**: only if the bridge can verify the sender
   (for example a chat user id bound in bridge config) and forwards it to the
   gateway over a socket only the bridge user can open, carrying a per-proposal
   one-time token from the outbound message. If the bridge cannot verify the
   sender, path 1 is the only approval path.

An approval names `payload_sha256`. If the payload changed, the approval does
not match and is ignored. Reject needs the same authentication. Expiry needs
none. Approve and reject are recorded with the approver identity (uid or
bridge-verified channel id).

Proposer feedback: `gateway_propose` returns `{proposal_id, state}` right away.
Agents poll `gateway_status`, or block on `bus_wait_for_event` for topic
`gateway.proposal.<id>`, which the gateway publishes to the bus on every state
change. Agents never hold a connection open for hours.

## 6. Executor: where it runs and how bypass is prevented

- **Host / user**: the prod host (tolltop-ai), as a dedicated user
  `khonliang-gw`. The systemd unit sets `ProtectHome=yes`, `PrivateTmp=yes`
  and `ReadWritePaths=` limited to the config roots, its state dir and its
  backup dir. `NoNewPrivileges=` stays off only because the exact-argv sudo
  entries below need it.
- **Privileges**: `khonliang-gw` gets
  - write ownership (or group write) of the allowlisted config roots;
  - a sudoers drop-in with **exact argv** entries only:
    `systemctl {restart,start,stop,reload,enable,disable} khonliang-*`,
    `systemctl daemon-reload`, `khonliang-deploy *`. No shells, no wildcards
    outside the unit/deploy argument;
  - DB access for catalog operations through the DB's own credentials file,
    readable only by `khonliang-gw`.
- **Executes** a fixed argv per kind (no shell), with a per-kind timeout, a
  per-target lock (one executing action per unit/file/DB at a time) and a
  sanitized env for every run (fixed `PATH`, no inherited secrets).

Bypass prevention. The gateway only helps once it is the **only** way to make
prod changes:

1. Remove `omp`'s and fleet agents' direct write access to prod config roots
   and unit files (move ownership to `khonliang-gw`, group-readable by
   `khonliang` where agents need to read config).
2. Remove `sudo` rights from agent users. Today's policy already forbids
   `sudo`/`systemctl`/`ssh` for omp. Phase 4 makes that technical, not just
   policy.
3. `journalctl` access: remove agent users from `systemd-journal` / `adm` so
   that raw journal reads go through `read` (and the filter) instead.
4. The bus `restart_agent` / `stop_agent` / `start_agent` skills stay for the
   bus's own supervisor. Their agent-facing MCP exposure moves behind the
   gateway, or is allowlisted to the gateway's caller identity (bus-side
   change, Phase 3).
5. The gateway socket is `0660 khonliang-gw:khonliang-gw-clients`. Agent users
   are in `khonliang-gw-clients` (propose/read/status only); approve/reject
   verbs check uid against `approvers`.

Residual risk: an agent running as `khonliang` still owns the fleet's own
files (e.g. the bus DB) and can change them without the gateway. Separating
fleet runtime data from prod config is part of Phase 4. Until then, the
gateway is a recorded, preferred path, not a hard boundary.

## 7. Output filtering

Every byte the gateway returns (read output, command stdout/stderr, dry-run
output, error text, diff summaries in notifications) goes through one filter.
Audit records store only **filtered** output.

### 7.1 Blocked secret-file reads

`secret_paths` (in the policy file) are glob patterns matched against
`realpath()` of every path argument, and against the resolved file for
`agent_log` sources:

- `**/.env`, `**/.env.*`, `<prod-env-dir>/*.env`
- `**/*.pem`, `**/*.key`, `**/id_rsa*`, `**/id_ed25519*`, `/home/*/.ssh/**`
- `**/.netrc`, `**/.git-credentials`, `**/credentials*.json`, `**/secrets/**`
- the TabbyAPI token file (path to be confirmed by Tim; not read for this
  design)
- the gateway's own DB credentials file and policy file

A matching path is rejected at policy time (rule `secret-paths`) **and**
rechecked by the executor right before it opens the file (against TOCTOU
symlink swaps: open with `O_NOFOLLOW` on the final component, then `fstat`
and compare device/inode with the resolved path).

### 7.2 Redaction patterns

Applied line by line, then over the whole buffer for multi-line blocks.
Matches are replaced with `<redacted:RULE_ID>` so readers can tell something
was removed and why.

| rule id | pattern (sketch) | covers |
|---|---|---|
| `kv-secret` | `(?i)\b([a-z0-9_]*(api[_-]?key\|admin[_-]?key\|secret\|token\|passw(or)?d\|private[_-]?key))\b(\s*[:=]\s*)(\S+)` → keep key and separator, redact value | TabbyAPI `api_key:` / `admin_key:` startup lines, YAML/INI/env-style lines |
| `dotenv` | `^\s*(export\s+)?[A-Z][A-Z0-9_]*\s*=\s*.+$` when the name matches `KEY\|TOKEN\|SECRET\|PASS\|CREDENTIAL` | `.env` content that slips through (e.g. printed by a service) |
| `bearer` | `(?i)\b(authorization:\s*)?(bearer\|token)\s+[A-Za-z0-9._~+/=-]{16,}` | HTTP auth headers in logs |
| `url-creds` | `\b[a-z][a-z0-9+.-]*://[^/\s:@]+:[^/\s@]+@` | DSNs, git remotes with credentials |
| `github` | `\b(gh[pousr]_[A-Za-z0-9]{36,}\|github_pat_[A-Za-z0-9_]{60,})\b` | GitHub tokens |
| `sk-style` | `\bsk-[A-Za-z0-9_-]{20,}\b` | OpenAI/Anthropic-style keys |
| `aws` | `\b(AKIA\|ASIA)[0-9A-Z]{16}\b`; `aws_secret_access_key` via `kv-secret` | AWS keys |
| `jwt` | `\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b` | JWTs |
| `pem-block` | `-----BEGIN [A-Z ]*PRIVATE KEY-----` … `-----END …-----` (multi-line) | private keys |
| `hex-near-key` | 32+ hex/base64 chars on the same line as a key-ish word | unlabelled keys printed after a label |
| `known-values` | exact match against current values of registered secrets (see below) | anything the regexes miss |

`known-values`: the gateway may load the **values** of a registered list of
secrets (e.g. TabbyAPI keys, from their files, as `khonliang-gw`) into memory
at start and on SIGHUP, and redact any exact occurrence. This is the only
rule that catches formats no regex anticipates. The values never leave the
gateway process and are never logged. Whether to do this is an open question:
it makes the gateway itself a holder of secrets.

Filter behaviour:

- **Fail closed**: if the filter raises, times out, or the output exceeds the
  size cap (default 1 MiB; truncated with a marker before filtering), the
  agent gets an error, not raw output.
- Tests: a fixture corpus of synthetic secret lines in each format (including a
  synthetic TabbyAPI-style startup block with fake `api_key:` and `admin_key:`
  values) must come out fully redacted. No real log or secret is used as a
  fixture.
- The filter is a library function, so the bus log skills (`bus_logs_query`,
  `bus_logs_distill`) and the log agent can reuse it later for agent logs that
  never touch the gateway (follow-up FR, out of scope here).

## 8. Audit log

Store: SQLite at `<gateway-state-dir>/audit.db`, owned by `khonliang-gw`, WAL
mode. Separate from the bus DB so bus resets or agent writes cannot touch it.

```sql
CREATE TABLE proposals (
  proposal_id     TEXT PRIMARY KEY,          -- ULID
  kind            TEXT NOT NULL,
  params_json     TEXT NOT NULL,             -- canonical JSON, secrets filtered
  payload_sha256  TEXT NOT NULL,
  reason          TEXT NOT NULL,
  refs_json       TEXT NOT NULL DEFAULT '[]',
  dry_run         INTEGER NOT NULL,
  idempotency_key TEXT,
  proposer_uid    INTEGER NOT NULL,
  proposer_pid    INTEGER,
  proposer_label  TEXT,                      -- bus-reported agent/session id (informational)
  created_at      REAL NOT NULL,
  expires_at      REAL NOT NULL,
  UNIQUE (proposer_uid, idempotency_key)
);

CREATE TABLE events (                        -- append-only; state = last event
  seq             INTEGER PRIMARY KEY AUTOINCREMENT,
  proposal_id     TEXT NOT NULL REFERENCES proposals(proposal_id),
  at              REAL NOT NULL,
  event           TEXT NOT NULL,             -- proposed|rejected_by_policy|auto_approved|pending_approval|
                                             -- approved|rejected|expired|executing|succeeded|failed|
                                             -- timed_out|conflict|unknown|cancelled
  actor           TEXT NOT NULL,             -- 'policy:<rule_id>' | 'uid:<n>' | 'bridge:<channel_id>' | 'gateway'
  detail_json     TEXT NOT NULL DEFAULT '{}',-- exit code, duration, filtered stdout/stderr (capped), backup path, error
  prev_hash       TEXT NOT NULL,
  hash            TEXT NOT NULL              -- sha256(prev_hash || canonical row), tamper evidence
);

CREATE TRIGGER events_no_update BEFORE UPDATE ON events BEGIN SELECT RAISE(ABORT, 'append-only'); END;
CREATE TRIGGER events_no_delete BEFORE DELETE ON events BEGIN SELECT RAISE(ABORT, 'append-only'); END;
```

`params_json` is stored after filtering. A `config_edit` diff that contains a
secret is redacted in the audit row, while the executor applies the original
in memory; the `payload_sha256` still identifies the exact payload.

Agents can read the audit log through `gateway_status` (their own proposals)
and `gateway_audit` (filtered list, read-only). Retention: keep everything
(volume is small). Large outputs are capped in `detail_json`. If a full output
is needed, it is stored as a filtered bus artifact and the event keeps the
ref. Every event is also published on bus topic `gateway.events` for
dashboards. The bus copy is not authoritative.

## 9. Failure and timeout behaviour

| situation | behaviour |
|---|---|
| Gateway down | `gateway_*` skills return an error. **No fallback** to direct execution. |
| Notify-bridge / omp-worker down | Proposal stays `pending_approval`. Gateway retries the notification with backoff and records `notify_failed` in `detail_json`. Local CLI approval still works. |
| No decision before `expires_at` (default 48 h; configurable per kind) | `expired`. Never executed. The proposer must resubmit. This matches unsupervised sessions, whose asks auto-cancel. |
| Approval for a changed payload | Ignored (hash mismatch) and logged. |
| `config_edit` base changed (`base_sha256` ≠ current) at execution time | `conflict`. Not applied. The proposer rebases and resubmits. |
| Patch does not apply cleanly | `failed` with filtered patch output. File untouched. |
| Execution exceeds per-kind timeout (e.g. deploy 15 min, restart 2 min, db_reset 5 min) | Process group killed. `timed_out`. No automatic retry. |
| Non-zero exit | `failed` with exit code and filtered stderr. No automatic retry or rollback. Rollback is a new proposal (config edits record the backup path to make that one step). |
| Gateway crashes during `executing` | On restart, those proposals get `unknown` and a human notification. Never re-executed automatically. |
| Duplicate submit (same uid + `idempotency_key`) | Returns the existing proposal. |
| Two proposals for the same target | Both may be approved. Execution is serialized by the per-target lock, and the second one's `base_sha256` check catches stale config diffs. |
| Filter or blocked-path check failure | Fail closed: error to the agent, raw output discarded, `failed` with reason `filter_error`. |

Config writes are atomic: write a temp file in the same directory, `fsync`,
keep a timestamped backup, `rename`. Post-checks (e.g. `yaml.safe_load`, or
`systemd-analyze verify` for units) run on the temp file before the rename. If
a post-check fails, the edit is not applied.

## 10. Rollout phases

0. **This proposal**, reviewed. Tim answers the open questions.
1. **Read gateway + filter.** Gateway process, `read` kind, blocked paths,
   redaction library with the synthetic fixture corpus, audit store. Agents use
   `gateway_read` for journals. This covers the TabbyAPI journal acceptance
   check. No privileges beyond journal read.
2. **Proposals + approvals for `config_edit` / `residency_policy_edit` and
   `agent_restart`.** Policy engine, CLI approval path, notify-bridge outbound,
   omp-worker question mirroring, executor with backups. This covers the
   config-edit acceptance check. Agents keep their old access, but AGENTS.md
   says to use the gateway (replacing today's "write what you would run into
   the FR and stop").
3. **`deploy`, `systemd`, `db_reset` (catalog), `command`.** Bus-side change
   to restrict agent-facing restart/stop/start skills. Optional bridge-inbound
   approval if sender verification is available.
4. **Enforcement.** Revoke agent sudo, journal group membership and write
   access to prod config and unit files. Separate fleet runtime data from
   config. The gateway becomes the only path.
5. **Tuning.** Expand auto-approve rules based on audit data (e.g. restarts of
   non-core agents, deploys of already-reviewed SHAs in a window).

Phases 1–3 are development work in PRs. Phase 4 changes users, groups, sudoers
and file ownership on prod. Those are prod actions that Tim performs or
approves. Agents write them up and do not execute them.

## 11. Open questions for Tim

1. **Repo placement**: gateway code under `bus/gateway/` in khonliang-bus
   (shares response envelopes and MCP adapter generation), or a separate
   `khonliang-gateway` repo (cleaner privilege boundary, matches "keep bus
   focused")?
2. **Approver identity**: which Unix user(s) are approvers for the local CLI?
   Can notify-bridge verify an inbound reply's sender well enough to count as
   an approval, or is the CLI the only approval path?
3. **Known-value redaction**: may the gateway load current secret values (e.g.
   TabbyAPI keys) into memory to redact exact matches, or regex rules only?
4. **Auto-approve scope**: besides reads and dry-runs, are restarts of
   non-core agents, or deploys of SHAs already merged to `main`,
   auto-approvable from day one?
5. **Expiry default**: is 48 h right for pending approvals, given answers can
   take hours?
6. **Phase 4 timing**: when should agent sudo, journal access and config write
   access be revoked, and who runs the change?
7. **DB reset catalog**: which named operations go into the first catalog
   (e.g. which DB/table the FAILED-entry reset targets)?
8. **TabbyAPI**: the token file path to add to `secret_paths`, and whether
   TabbyAPI can be configured to stop logging keys at startup. Fixing it at
   the source is worth doing alongside the filter.
