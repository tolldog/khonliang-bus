"""The distill agent — a separate, ordinary agent (design D1).

Reuses the L1 playbook wholesale: stdlib + ``websockets`` + ``sqlite3``, no
``bus.server`` imports, explicit ``agent_type`` (the id-derived default for
``log-distill`` would collide into ``log``), heartbeat every ~20s, payloads
nested under ``"result"``, WARNING+ logging (``log-distill.log`` lands inside
the very glob the L1 tailer sweeps — chatty logging would self-amplify).

The WS loop is deliberately its OWN copy, not shared code with L1: the L2↔L1
invariant is *no shared deploy lifecycle* — a distill loop change must never
touch the debugging floor's code path (design D1). What IS shared is the
substrate *contract* (▸D2): this agent opens the same ``substrate.db``
read-only; the log agent remains the sole writer.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from typing import Any

import websockets

from bus.log_agent.substrate import SqliteSubstrate
from bus.log_distill.transforms import (
    ALL_TRANSFORMS,
    TransformEngine,
    render_results,
)

logger = logging.getLogger("log_distill")

HEARTBEAT_INTERVAL_S = 20.0

#: Per-call bounds (design D3 — L2 must not hog the host): the row cap keeps
#: the NEWEST slice of the window (▸D1, via scan()); the wall-clock budget is
#: a backstop that stops the scan where it stands. Either marks the output
#: truncated — an explicit cap, never a silent one.
MAX_SCAN_ROWS = 200_000
SCAN_BUDGET_S = 10.0
_BUDGET_CHECK_EVERY = 1_000

#: self_test staleness threshold (▸D6): REPORTED, not failed — L2 cannot
#: distinguish an idle fleet from a stalled forwarder; proving pipeline
#: freshness is L1's write-probe self_test's job.
STALE_INGEST_S = 300.0

SKILLS = [
    {
        "name": "logs_distill",
        "description": (
            "Distilled fleet-log summary over a time window: error clusters, "
            "traceback dedup (first occurrence verbatim), latency "
            "transitions, per-agent rate anomalies, cross-agent coincidence "
            "correlations, reduction ratio. All run by default; each "
            "reports itself in errors[] when its signal isn't in the "
            "window rather than returning an empty-but-plausible field. "
            "Best-effort acceleration — raw access is the log agent."
        ),
    },
    {
        "name": "substrate_status",
        "description": "Read-side substrate view: reachable, row count, ingest lag.",
    },
    {
        "name": "self_test",
        "description": (
            "Read-only probe: scan the last hour, run the Phase-1 transforms, "
            "verify structure; reports (not fails on) ingest staleness."
        ),
    },
    {
        "name": "health_check",
        "description": "Cheap liveness probe (bus_diagnose compatibility).",
    },
]

WELCOME = {
    "agent_type": "log-distill",
    "role": "distills fleet logs into signal: clusters, dedup, reduction ratio",
    "mission": (
        "average the noise, preserve the features — a 10x outlier survives "
        "verbatim; every cap is marked, never silent"
    ),
    "boundaries": (
        "read-only over the substrate, best-effort; raw access is the log "
        "agent (bus_logs_query), the L0 files are the floor"
    ),
}


class LogDistillAgent:
    def __init__(
        self,
        agent_id: str,
        bus_url: str,
        log_dir: str,
        substrate: SqliteSubstrate | None = None,
    ):
        self.agent_id = agent_id
        self.bus_url = bus_url
        # Absolutize for the same reason as L1: a relative --log-dir under the
        # agent's own cwd would read a convincing EMPTY substrate.
        self.log_dir = os.path.abspath(log_dir)
        # read_only touches nothing at construction; a missing substrate.db
        # fails per-call and is reported unreachable — honest degradation.
        self.substrate = substrate or SqliteSubstrate(
            os.path.join(self.log_dir, "substrate.db"), read_only=True
        )
        self._stop = asyncio.Event()

    # -- skills (synchronous; dispatched via to_thread — see _messages) --

    def skill_logs_distill(self, args: dict[str, Any]) -> dict[str, Any]:
        agent_id = args.get("agent_id") or None
        since = float(args.get("since", 0.0))
        until = float(args["until"]) if args.get("until") is not None else None
        detail = args.get("detail") or "brief"
        requested = list(args.get("transforms") or ALL_TRANSFORMS)

        # Two queries, honestly counted (design D3): one indexed window COUNT
        # for raw_line_count + one shared streaming pass for every transform.
        # A substrate error here propagates: the bus route turns any error
        # into the limp verdict pointing one layer down (design D5).
        raw_line_count = self.substrate.count(
            since=since, until=until, agent_id=agent_id
        )
        engine = TransformEngine(requested)
        scanned = 0
        effective_since: float | None = None
        budget_hit = False
        deadline = time.monotonic() + SCAN_BUDGET_S
        for row in self.substrate.scan(
            since=since, until=until, agent_id=agent_id, max_rows=MAX_SCAN_ROWS
        ):
            if effective_since is None:
                effective_since = row["ts"]
            engine.push(row)
            scanned += 1
            if scanned % _BUDGET_CHECK_EVERY == 0 and time.monotonic() > deadline:
                budget_hit = True
                break
        results, errors = engine.finish()

        # D7's formula: clusters + first_occurrences + transitions +
        # correlations + anomalies. Phase-2 results carry none of the
        # Phase-1 keys — omitting them here would silently inflate
        # reduction_ratio (the count must track every output key, not just
        # the ones that existed when this fold was Phase 1).
        output_units = 0
        for res in results.values():
            output_units += len(res.get("clusters", []))
            output_units += len(res.get("first_occurrences", []))
            output_units += len(res.get("transitions", []))
            output_units += len(res.get("correlations", []))
            output_units += len(res.get("anomalies", []))
        summary: dict[str, Any] = {
            "window": {"since": since, "until": until, "agent_id": agent_id},
            "raw_line_count": raw_line_count,
            "scanned_rows": scanned,
            # The count can race ingest by a sweep; only under-scan means
            # truncation ("the window you asked for" vs "the one you got").
            "truncated": budget_hit or scanned < raw_line_count,
            "effective_since": effective_since,
            "reduction_ratio": raw_line_count / max(1, output_units),
            "transforms_run": sorted(results),
            "detail": detail,
            "partial": bool(errors),
            "errors": errors,
            **render_results(results, detail),
        }
        if budget_hit:
            summary["budget_exhausted_s"] = SCAN_BUDGET_S
        return summary

    def skill_substrate_status(self, args: dict[str, Any]) -> dict[str, Any]:
        # The writer-side fields (retention, drops) are L1's to report; the
        # read side adds only its mode.
        st = self.substrate.status()
        st.pop("retention_window_s", None)
        st.pop("drop_count_24h", None)
        return {**st, "read_only": True}

    def skill_self_test(self, args: dict[str, Any]) -> dict[str, Any]:
        """Read-only by design (▸D6): the write path belongs to L1's
        self_test. A readable-but-stale substrate would pass a naive read
        test, so ingest lag is REPORTED alongside — stale is a flag, not a
        failure (an idle fleet looks identical to a stalled forwarder from
        the read side)."""
        st = self.substrate.status()
        if not st.get("reachable"):
            return {"ok": False, "error": "substrate unreachable", **st}
        summary = self.skill_logs_distill({"since": time.time() - 3600.0})
        structure_ok = all(
            k in summary
            for k in ("raw_line_count", "reduction_ratio", "partial", "errors")
        )
        lag = st.get("ingest_lag_s")
        return {
            "ok": structure_ok,
            "structure_ok": structure_ok,
            "transforms_run": summary.get("transforms_run", []),
            "ingest_lag_s": lag,
            "stale": lag is not None and lag > STALE_INGEST_S,
            "read_only": True,
        }

    def skill_health_check(self, args: dict[str, Any]) -> dict[str, Any]:
        return {"ok": True, "agent_id": self.agent_id, "substrate": self.substrate.substrate_type}

    def handle_message(self, data: dict[str, Any]) -> dict[str, Any] | None:
        """Dispatch one bus message; synchronous and side-effect-contained so
        the protocol behavior is testable without a socket (the L1 idiom)."""
        if data.get("type") != "request":
            return None  # pong / learnings / unknown types — tolerate silently
        cid = data.get("correlation_id", "")
        op = data.get("operation", "")
        args = data.get("args") or {}
        handler = getattr(self, f"skill_{op}", None)
        if handler is None:
            return {
                "type": "error", "correlation_id": cid,
                "error": f"unknown operation {op!r}", "retryable": False,
            }
        try:
            # The bus unwraps result.get("result") — nesting is mandatory.
            return {"type": "response", "correlation_id": cid, "result": handler(args)}
        except Exception as e:  # a bad query must not kill the agent loop
            logger.warning("skill %s failed: %s", op, e)
            return {"type": "error", "correlation_id": cid, "error": str(e), "retryable": True}

    def register_payload(self) -> dict[str, Any]:
        return {
            "type": "register",
            "id": self.agent_id,
            # Explicit: the bus's id-derived default for "log-distill" is "log".
            "agent_type": "log-distill",
            "pid": os.getpid(),
            "version": "0.1.0",
            "skills": SKILLS,
            "collaborations": [],
            "welcome": WELCOME,
        }

    # -- connection --

    def _ws_target(self) -> tuple[str, str | None]:
        """(uri, uds_path) for the bus WS per the transport contract."""
        if self.bus_url.startswith("unix://"):
            return "ws://localhost/v1/agent", self.bus_url[len("unix://"):]
        base = self.bus_url.replace("https://", "wss://").replace("http://", "ws://")
        return base.rstrip("/") + "/v1/agent", None

    async def _connect(self):
        uri, uds = self._ws_target()
        if uds is not None:
            return await websockets.unix_connect(uds, uri=uri)
        return await websockets.connect(uri)

    async def _session(self) -> None:
        """One connected session: register, then serve until disconnect."""
        ws = await self._connect()
        try:
            await ws.send(json.dumps(self.register_payload()))
            ack = json.loads(await asyncio.wait_for(ws.recv(), timeout=10))
            if ack.get("type") != "registered":
                raise RuntimeError(f"register rejected: {ack}")
            logger.warning("log-distill registered (bus=%s, dir=%s)", self.bus_url, self.log_dir)

            async def _heartbeats():
                while True:
                    await asyncio.sleep(HEARTBEAT_INTERVAL_S)
                    await ws.send(json.dumps({"type": "heartbeat"}))

            async def _messages():
                async for raw in ws:
                    try:
                        data = json.loads(raw)
                    except json.JSONDecodeError:
                        continue
                    # to_thread, unlike L1's inline dispatch: a distill scan
                    # runs up to SCAN_BUDGET_S — inline it would starve the
                    # heartbeat loop toward the 90s staleness threshold (the
                    # exact degradation D1 pulled distill out of L1 to avoid).
                    reply = await asyncio.to_thread(self.handle_message, data)
                    if reply is not None:
                        await ws.send(json.dumps(reply))

            tasks = [
                asyncio.create_task(coro())
                for coro in (_messages, _heartbeats)
            ]
            try:
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for t in done:
                    t.result()  # surface the terminating exception (disconnect)
            finally:
                for t in tasks:
                    t.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            await ws.close()

    async def run(self) -> None:
        """Serve forever, reconnecting with backoff — best-effort, but not
        flaky-effort: a bus restart must not require a manual distill kick."""
        backoff = 1.0
        while not self._stop.is_set():
            try:
                await self._session()
                backoff = 1.0
            except Exception as e:
                logger.warning("bus session ended (%s); reconnecting in %.0fs", e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30.0)
