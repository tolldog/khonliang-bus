# Fleet logging design (fr_khonliang-bus_70862caa, _331fadc8)

Design-invariant pass done BEFORE implementation (per
`design-invariant-first-for-statemodel-frs`), then adversarially reviewed;
the review's confirmed flaws are folded in below (marked ▸R).

## The invariant (load-bearing)

**Every debugging layer must work with all layers above it dead — and no layer
may degrade the one below it.** (▸R4: a log-file failure must never break agent
launch; that would make L0 worse than today's DEVNULL.)

| Layer | What | Works when… |
|---|---|---|
| L0 | Per-agent log **files** written by the bus | …log agent, substrate, and distill are all dead. `tail -f` / `grep` is the floor. |
| L1 | **Log agent**: tail → substrate; raw `log_query` | …distill is uninstalled / broken / mid-deploy. |
| L2 | **Distill** (`_331fadc8`): clusters, dedup, anomalies | best-effort acceleration; never required by any debugging path. |

Consumers that must honor "log agent down ≠ broken": `bus_logs_query` (clear
*"log agent unreachable — raw files at `<dir>`"* verdict, synthesized
**bus-side** where `agent_log_dir` is known — ▸R9), `bus_diagnose` (log fields
null + flagged; no change today), the supervisor (ordinary agent, no special
casing — verified).

## Current state (facts, verified)

- `_start_process` spawns agents with `stdout=DEVNULL, stderr=DEVNULL` — agent
  output is **discarded**. L0 does not exist yet.
- Production: bus runs from `/opt/khonliang/bus`; `/opt/khonliang/logs/` exists
  (empty) as the intended log home. Dev uses repo-relative paths.
- `khonliang-bus-lib` is NOT a bus dependency; `websockets` IS.
- The bus config dict is built in `__main__.py` — a new key needs real CLI/env
  plumbing (▸R8), there is no YAML path.

## PR 1 — L0: the bus writes the files

1. **Redirect**: `_start_process` opens `<agent_log_dir>/<agent_id>.log` in
   append mode, passes it as `stdout` with `stderr=subprocess.STDOUT`, and
   **closes the parent's copy immediately after `Popen` returns** (▸R2: the
   child owns the only fd; nothing is stored, so the supervisor's five
   direct-`_processes` mutations can't leak handles, and bus restart is safe).
2. **Never break the spawn** (▸R4): `agent_log_dir` is mkdir'd once at startup;
   any per-agent open/rotate failure logs a warning and falls back to
   `DEVNULL`. No log-file error may propagate out of the redirect block — an
   exception there would feed `autostart_failed` and the supervisor's give-up.
3. **Rotate-at-start** (▸R3): inside `_start_process`, before opening — if the
   file exceeds `agent_log_max_bytes` (default 50MB), rename to `.log.1`.
   Missing file = success; **any rotation error is swallowed** (warn + skip).
   Depth-1 `.log.1` means a crash-loop overwrites earlier evidence — accepted
   trade-off, bounded by the supervisor give-up ceiling (▸R6c) and by the size
   gate (only >cap generations rotate at all). The tailer's generation check
   counts an overwritten backlog via `record_drop` (`drop_count_24h`), so the
   loss is observable. Deeper retention requires the tailer to own `.log.1`
   lifecycle (delete-after-drain + rename-race guards) — follow-up scope.
4. **Unbuffered children** (▸R5): `env={**os.environ, "PYTHONUNBUFFERED": "1"}`
   — Python children block-buffer stdout to files (~8KB), so crash-adjacent
   lines (the ones that matter) would sit in a buffer lost on SIGKILL.
   Documented as the convention for non-Python agents too.
5. **The bus's own log**: `bus.log` in the same dir via `RotatingFileHandler`
   (▸R6b: the bus is long-lived; rotate-at-start doesn't apply to it; the bus
   owns its handle so in-process rotation is safe). Also guarded — unwritable
   dir skips the handler with a warning.
6. **Plumbing** (▸R8): `--log-dir` CLI flag + `KHONLIANG_BUS_LOG_DIR` env in
   `__main__.py` → `config["agent_log_dir"]`; default `logs/agents`
   (cwd-relative, matching `--db data/bus.db`); production sets
   `/opt/khonliang/logs`. `agent_log_max_bytes` likewise (env only).
7. **Mid-flight rotation** is logrotate territory and MUST be `copytruncate`
   (▸R6a: the child holds the fd with no reopen signal — rename-based rotation
   silently diverts writes to the renamed file). The tailer's
   `size < offset → truncation` rule is consistent with copytruncate.

**The file is the local queue**: when the log agent is down the file keeps
growing; forwarding resumes from the persisted offset (see tailer rules).

## PR 2 — L1: the log agent

**Process/module**: `python -m bus.log_agent` — module `bus/log_agent/`, no
imports from `bus.server` (stdlib + `websockets` + `sqlite3`), installed and
supervised like any agent. Must accept the spawn CLI contract
`--id <id> --bus <url> --config <path>` (that's what `_start_process` appends).
`discover_bus()` + `_socket_live` move to a dependency-free `bus/discovery.py`
(shared with the MCP adapter, which currently drags in the optional `mcp`
package). The agent converts `http://host:port` → `ws://host:port/v1/agent`
and supports `unix://<sock>` via `websockets.unix_connect`.

**WS protocol** (verified against `handle_agent_ws`):
- Register with **explicit** `agent_type: "log-agent"` (the id-derived default
  for `log-agent` would be `"log"` — ▸R-secondary), real `pid`, skills incl.
  `health_check` (▸R7: `bus_diagnose` probes `health_check` and flags agents
  without it as unprobeable), and a `welcome`.
- Requests arrive as `{"type": "request", operation, args, correlation_id,...}`;
  reply `{"type": "response", correlation_id, "result": {...}}` — the payload
  MUST nest under `"result"`.
- Heartbeat every ~20s (staleness threshold is 90s; a stale row is excluded
  from type routing). Long queries must not block the heartbeat loop.
- Tolerate unknown message types.

**Skills**: `log_query(agent_id?, since, until?, level?, pattern?, limit=200)`,
`substrate_status()`, `self_test()` (probe line → ingest → query round-trip),
`health_check()` (▸R7).

**Quiet logging** (▸R-secondary): the log agent's own stdout lands in
`log-agent.log` *inside the glob it tails* — per-record INFO logging would
self-amplify. Its own logging is WARNING+ / batched summaries only.

**Tailer rules** (▸R1, ▸R10 — the correctness core):
- Poll 0.5s over `<agent_log_dir>/*.log`; per-file `(path, inode, offset)`
  persisted in the substrate DB.
- **Offset only ever advances to the last `\n`** — a partial tail line is
  carried to the next poll, never ingested as a fragment (▸R10).
- **On inode change (rotation): drain the old file first.** Read
  `[offset, EOF)` from `.log.1` (same inode) and ingest it BEFORE resetting to
  the new file at 0 (▸R1 — without this, a supervisor restart during a
  log-agent outage silently drops the whole unforwarded backlog, defeating the
  file-as-queue guarantee).
- `size < offset` on the same inode → copytruncate; reset to 0.
- Parse: `agent_id` from filename; timestamp+level best-effort from the
  standard `%(asctime)s %(name)s %(levelname)s %(message)s` shape; fallback
  `ts=ingest-time, level=None`. Parse failure never drops a line.

**Substrate contract** (`bus/log_agent/substrate.py`): `ingest(records)`,
`query(...)`, `status()`. Phase 1: SQLite at `<agent_log_dir>/substrate.db`
(own file, never the bus DB); `pattern` is escaped-LIKE substring matching —
predictable grep semantics, fast at single-host fleet volume (FTS5 is a
Phase-2 optimization if volume demands; token-matching semantics would also
surprise grep-minded callers). Retention `retention_days` (default 14,
`KHONLIANG_LOG_RETENTION_DAYS`), enforced at startup + daily. Loki/Elastic are
Phase 2 (mechanical by contract).

**Running it**: `python -m bus.log_agent [--id log-agent] [--bus <url>]
[--log-dir <dir>]` — bus auto-discovered when omitted; `--log-dir` must match
the bus's. Install it like any agent
(`command=.venv/bin/python, args=["-m", "bus.log_agent"]`) and
autostart/supervision apply normally.

**Bus passthrough + limp mode** (▸R9): a thin bus route `GET /v1/logs/query`
forwards to the log agent via normal routing; on no-healthy it synthesizes the
limp verdict *with* `agent_log_dir` (which only the bus knows). The MCP tool
`bus_logs_query` calls that route. The MCP adapter never needs bus config.

## Phasing

- **PR 1 (L0)**: items above — small, immediately valuable alone. (landed #55)
- **PR 2 (L1)**: discovery extraction; `bus/log_agent/`; passthrough + limp.
  (landed #56)
- **`_331fadc8` distill (L2)**: designed below; ships as its own PRs.
- **Later, separate FRs**: Phase-2 substrate adapters; Phase-3 bus log events.

---

# L2 — distill (fr_khonliang-bus_331fadc8)

Design-invariant pass done BEFORE implementation (same discipline as L0/L1
above), then adversarially reviewed against the landed L1 code (codex,
gpt-5.4); confirmed flaws folded in (marked ▸D1–▸D6).

## The invariant, applied to L2

Two clauses of the fleet invariant bind here, plus the distill discipline:

1. **L1/L0 work with L2 dead** — uninstalled, crashed, mid-deploy, broken.
   Nothing below may *reference* distill except through a best-effort call
   that degrades to a limp verdict.
2. **L2 must not degrade L1/L0** — structurally, not by discipline: no writes
   to the substrate, no scan load inside the log agent's process, no shared
   process fate, no shared deploy lifecycle.
3. **Distill discipline** (`project_reviewer_distill_principle`): average the
   noise, preserve the features — a 10×-outlier survives verbatim; reduction
   is observable (`reduction_ratio`); every cap is marked, never silent.

The scope test from the FR: anything that would break debugging when distill
is removed is out of scope here and belongs in `_70862caa`.

## Decisions

**D1 — separate process, ordinary agent.** `python -m bus.log_distill`,
module `bus/log_distill/`, agent id `log-distill`, **explicit**
`agent_type: "log-distill"` (the id-derived default would collide into
`"log"` — same trap as L1). In-process skills on the log agent were
considered and rejected on the invariant: (a) shared process fate — a distill
OOM or poison query would crash-loop the debugging floor, the exact forbidden
degradation; (b) log-agent skills run synchronously in the message loop, so a
heavy distill would starve the 20s heartbeat toward the 90s staleness
threshold; (c) distill will iterate fast under dogfood, and a distill deploy
must not blip raw `log_query`; (d) Phase 3 (LLM narrative) needs a process
that can block on long calls. Reuses the L1 playbook wholesale: stdlib +
`websockets` + `sqlite3` only, no `bus.server` imports, `discover_bus()`,
spawn CLI contract `--id/--bus/--config` plus `--log-dir`, supervised like
any agent. **Quiet logging** WARNING+ — `log-distill.log` lands inside the
very glob the tailer sweeps, same self-amplification hazard as L1.

**D2 — reads the substrate directly via the adapter contract, read-only;
NOT through the log agent's `log_query` skill.** Routing scans through L1's
WS skill would (a) put the scan work inside the log agent's synchronous
message loop — the degradation D1 exists to prevent; (b) marshal the window
through JSON-over-WS behind `query`'s 5000-row cap, forcing pagination;
(c) couple L2 availability to L1 process liveness — the layers are
*independently* best-effort, and a log-agent deploy must not take distill
down with it (or vice versa). Instead the distill agent instantiates the same
substrate adapter against `<log_dir>/substrate.db` in a new **read-only
mode**: opens `file:...?mode=ro` (WAL supports concurrent readers), skips
DDL and retention. Read-only is the *structural* form of "no degradation
below": distill cannot write, corrupt, or lock out the writer. The log agent
remains the sole writer. The dependency is on the substrate **contract**, not
the SQLite implementation — a Phase-2 Loki adapter serves both layers.

Contract additions this requires:
- `SqliteSubstrate(path, read_only=True)` — `mode=ro` URI, no
  `executescript`, no `enforce_retention` (both are writer-only concerns).
- `scan(since, until, agent_id?, max_rows) → iterator` over rows **ascending
  by `id`**, with `id` exposed. `id` — not `(ts, id)` — is the load-bearing
  order: per-agent, `id` order IS file order (the tailer sweeps one file at
  a time and `executemany` preserves list order), whereas `ts` mixes parsed
  asctime with per-sweep ingest time, so a traceback split across two sweeps
  gets two ingest timestamps and same-agent parsed-ts rows can sort
  *between* its halves in `(ts, id)` order. The window filter still applies
  on `ts`; ordering is by `id`. `query()` stays a bounded debugging surface;
  `scan()` is the bulk read.
- ▸D1: when the window holds more than `max_rows`, `scan()` yields the
  **newest** `max_rows` rows (seed the start id from the tail of the window,
  then iterate ascending from it) — a naive ascending cap would keep the
  *oldest* slice and silently drop the recent incident data the operator is
  almost certainly after. The output reports `effective_since` (ts of the
  first scanned row) alongside `truncated: true`, so "the window you asked
  for" vs "the window you got" is explicit.
- ▸D3: `scan()` is **chunked keyset pagination** (`id > last_id … LIMIT
  batch`, a fresh short-lived read transaction per batch), never one long
  streamed read transaction — a reader snapshot held for the whole iteration
  would pin WAL checkpoint truncation while the log agent ingests on 0.5s
  sweeps, growing `substrate.db-wal` under exactly the sustained-ingest
  conditions distill gets called in. Chunking gives up snapshot isolation
  across batches, which is fine for append-only log rows bounded by `until`.
- ▸D4: the writer (L1) adds `CREATE INDEX IF NOT EXISTS idx_log_lines_ts ON
  log_lines(ts)` — the existing `(agent_id, ts)` index cannot serve
  fleet-wide window seeks or the window `COUNT`, so without it "O(n)
  streaming" would really be O(table). Backward-compatible one-line DDL,
  owned by the writer (a read-only connection can't create it); ships in
  L2 PR 1 as a small L1 change.

Known read-only edge, accepted: if the writer crashed leaving the WAL
needing recovery, a `mode=ro` connection gets `SQLITE_READONLY_RECOVERY`
until the log agent restarts and recovers it. Distill then reports the
substrate unreachable — honest best-effort degradation, and the same
incident already has L1 down, so the caller is on the L0 floor anyway.

Known read-only edge, accepted: if the writer crashed leaving the WAL
needing recovery, a `mode=ro` connection gets `SQLITE_READONLY_RECOVERY`
until the log agent restarts and recovers it. Distill then reports the
substrate unreachable — honest best-effort degradation, and the same
incident already has L1 down, so the caller is on the L0 floor anyway.

**D3 — stateless, on-demand, pure.** No background pipeline, no derived
tables, no distill state anywhere. `logs_distill` computes every requested
transform in one shared streaming pass over `scan()` per call, plus one
indexed window `COUNT` for `raw_line_count` (▸D4 — two queries, honestly
counted; the COUNT rides `idx_log_lines_ts`). State is the thing
that can be stale, corrupt, or mid-migration — a pure function is best-effort
*by construction*: uninstalling L2 strands nothing, and there is no derived
store whose freshness anyone can come to depend on. All Phase-1/2 transforms
are O(n) with small keyed state (counters per cluster hash), so a single
shared pass suffices.

Bounds (invariant clause 2 — L2 must not hog the host either): per-call
`max_scan_rows` (default 200k) and a wall-clock budget (default 10s). The
row cap selects the **newest** slice of the window (▸D1, see `scan()`); the
wall-clock budget is a backstop that stops the scan where it stands. Either
marks the output `truncated: true` with `scanned_rows` + `effective_since`
— an explicit cap, never a silent one; the raw window stays fully reachable
through `bus_logs_query`.

**D4 — per-transform isolation.** Each requested transform's fold step runs
guarded; one failure → an entry in `errors: [{transform, error}]` +
`partial: true`, the others still return populated (FR acceptance,
verbatim). A transform that cannot run for want of signal (see
latency_transition) reports itself in `errors` rather than returning an
empty-but-plausible field.

**D5 — surface mirrors L1's, and shares its hardened dispatch.**
`bus_logs_distill` MCP tool → `GET /v1/logs/distill` → normal routing to
`log-distill`. The four hard-won dispatch rules on `/v1/logs/query`
(canonical-id-first with an agent_type check against squatters, fall back to
type routing, dispatch exceptions caught into the limp path, any error →
limp verdict never 500/200-with-error) get **factored into a shared helper**
used by both routes rather than duplicated. L2's limp verdict points **one
layer down**, not to the files: 503
`{"error": "distill agent unreachable", "hint": "distill is best-effort —
query raw logs via bus_logs_query"}`. If L1 is also down, `bus_logs_query`'s
own verdict already points to the L0 files — each layer's limp verdict names
the layer below it, so a caller walks down the ladder without any layer
needing to know the whole ladder's health.

**D6 — skills.** `logs_distill(agent_id?, since, until?, transforms?,
detail='brief')`, `substrate_status()` (read-side view: reachable, row count,
lag), `self_test()` (read-only: scan the last hour, run the Phase-1 transforms,
verify structure + substrate reachable — it must NOT write; the write path
belongs to L1's self_test. ▸D6: a readable-but-stale substrate would pass a
naive read test, so self_test also reports `ingest_lag_s` and a
`stale: bool` against a threshold — *reports*, not fails: L2 cannot
distinguish an idle fleet from a stalled forwarder, and proving pipeline
freshness is exactly what L1's write-probe self_test is for), `health_check()`
(bus_diagnose probes it — ▸R7 applies), registration carries a `welcome`
with boundaries ("read-only, best-effort; raw access is the log agent").

**D7 — output: the FR's `DistilledLogSummary`, with these commitments.**
- `raw_line_count` from a window COUNT; `reduction_ratio =
  raw_line_count / max(1, output_units)` where output_units = clusters +
  first_occurrences + transitions + correlations + anomalies.
- **10×-outlier rule**: a count-1 cluster is a feature, not noise — always
  included with its sample; the first occurrence of each traceback is
  preserved **verbatim** in `traceback_first_occurrences`.
- Caps are explicit: `error_clusters` returns top-K by count (default 50)
  plus singletons up to K, with `omitted_clusters: n` / `omitted_singletons:
  n` markers when a pathological window overflows — marked omission + the raw
  escape hatch is the honest resolution of bounded-output vs
  preserve-everything (distill is acceleration, raw is access).
- `detail` gates *rendering*, not retention: `compact` = hashes+counts only;
  `brief` (default) = samples capped with `truncated: true` markers; `full` =
  verbatim. A caller seeing a truncated sample re-asks at `detail=full` or
  falls to raw query.
- **No artifact-store dependency.** Everything is inline. The store agent
  sits above the debugging substrate; distill output referencing artifacts
  would make debugging depend on a system being debugged.

**D8 — Phase-1 transforms** (statistical, deterministic, token-free):
- *Traceback reassembly* (precondition for both): group the scanned window
  per agent, ordered by `id` (= file order; see D2 — `ts` is unreliable for
  contiguity); a traceback opens at a `Traceback (most recent call last):`
  row (level=None parse-fallback rows — verified tailer behavior), continues
  through **id-adjacent** level=None rows that are indented or `File
  `-prefixed, and closes at the first non-indented row (the `ExcType:
  message` line). ▸D2 **headline absorption**: a `logger.exception(...)`
  event lands as one parsed WARNING/ERROR/CRITICAL headline row immediately
  followed by the level=None traceback body — the id-adjacent preceding
  headline is absorbed into the traceback event (rides the cluster as its
  headline sample) and is **excluded from error clustering**, otherwise one
  incident double-counts as a traceback cluster *and* an error cluster. A
  window boundary that slices a traceback leaves orphan continuation rows,
  which fall through to line clustering — degradation, not loss.
  Python-shaped only; the fleet is Python.
- *Traceback hash*: over the frame skeleton — the ordered
  `(basename(file), funcname)` pairs + the final exception **type**. The
  message is excluded (it carries variable data); line numbers are excluded
  (clusters must survive deploys). Cluster record: `{traceback_hash, count,
  first_seen, last_seen, agent_ids, sample}` where sample = the exception
  line; the full first occurrence goes to `traceback_first_occurrences`.
- *Error clustering* (non-traceback WARNING/ERROR/CRITICAL rows): template
  key = `level` + message with minimal documented masks — digit runs,
  ≥8-char hex runs, UUID shapes → placeholders. Key is cross-agent (an
  `agent_ids` set rides the cluster); count/first_seen/last_seen/sample
  (first occurrence, verbatim).

**D9 — Phase-2 transforms** (designed now, shipped second):
- *latency_transition* depends on a duration signal existing in log lines.
  That dependency is honest: if the window contains no parsable durations,
  the transform reports `{transform: 'latency_transition', error: 'no
  duration signal in window'}` — never a silently-empty field. If the fleet's
  logs lack durations, adding them is a small L0/bus logging follow-up, not a
  distill workaround.
- *anomaly*: per-agent line-rate and error-rate envelopes (rolling mean ±
  k·σ over minute buckets within the window); an excursion is reported with
  its raw payload (do not aggregate away — FR).
- *correlation*: notable events into 60s bins; coincident cross-agent pairs
  reported with counts as coincidence only — no causation claims (FR).
  ▸D5: scoped to signals actually **derivable from tailed log lines** —
  error-cluster spikes, plus textual reconnect/registration markers where an
  agent happens to log them. The substrate holds nothing but tailed `*.log`
  lines; there is no bus event stream in it (that's the later "Phase-3 bus
  log events" FR). Where a signal class is absent from the window, the
  transform says so (same honest no-signal rule as latency_transition)
  rather than returning empty-but-plausible correlations.

**D10 — `bus_diagnose` enrichment ships in PR 2, not PR 1.** When available,
distill output enriches the *recommendation* field only — the verdict path
is never touched (FR hard rule). The call is best-effort with a short
timeout inside try/except. PR 1 stays free of consumer coupling so the
best-effort guarantee is testable before anything consumes L2.

## Invariant test (what must hold at review time)

- Distill uninstalled → the only references are the route + MCP tool, both
  degrading to the limp verdict; `bus_diagnose` verdicts unchanged;
  `bus_logs_query` and L0 files untouched.
- Distill crashes mid-query → its process dies alone; supervisor restarts it;
  L1 heartbeats never blip.
- One transform throws → the others return; `partial: true` + `errors[]`.
- Distill scanning during heavy ingest → WAL concurrent reader in short
  chunked read transactions (▸D3): writes are never blocked AND checkpoint
  truncation is never pinned — "read-only" alone doesn't guarantee the
  latter; the chunking does.
- Substrate corrupt/unreachable → distill reports it in its own
  `substrate_status`; the L0 files remain the floor (that failure is L1's to
  report too — distill adds no new failure mode below itself).

## L2 phasing

- **PR 1 (Phase 1)**: substrate `read_only` + chunked `scan()` +
  `idx_log_lines_ts` (writer-side DDL, ▸D4); `bus/log_distill/`
  (`transforms.py` pure functions, `agent.py`, `__main__.py`); error_cluster
  + traceback_dedup; route + MCP tool + the factored shared dispatch helper;
  tests (pure-unit transforms, sync protocol handler, route limp verdict).
- **PR 2 (Phase 2)**: latency_transition + anomaly + correlation (+ the
  duration-signal L0 follow-up if the fleet's logs lack one);
  `bus_diagnose` recommendation enrichment.
- **Phase 3 (separate FR, later)**: opt-in `narrative=true` LLM summary,
  disabled by default, routed to local models per token economy.

## L2 out of scope (per FR)

Substrate ownership/swap, forwarding, raw query (all `_70862caa`);
hard-dependency consumers; alert routing; archival; LLM narrative by
default.

## Out of scope (per FR)

External substrate beyond the sqlite demo adapter; multi-host; substrate auth;
distill/aggregation/anomaly detection.
