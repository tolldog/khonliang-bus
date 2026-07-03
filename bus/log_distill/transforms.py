"""Phase-1 distill transforms — pure, deterministic, token-free.

Distill discipline (fr_khonliang-bus_331fadc8): average the noise, preserve
the features. A count-1 cluster is a feature, not noise — always included
with its sample; the first occurrence of each traceback is preserved
verbatim; every cap is marked, never silent.

Input rows are the substrate ``scan()`` shape
(``{id, ts, agent_id, level, message}``) ascending by ``id`` — per-agent,
id order IS file order (design ▸D2), which is what makes streaming traceback
reassembly sound. All transforms fold in ONE shared pass with small keyed
state (design D3); each fold is isolated so one failure never empties the
others (design D4).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from dataclasses import dataclass, field
from typing import Any

#: Cluster cap per kind (design D7): top-K multi-count clusters by count,
#: plus up to K singletons — overflow is reported via omitted_* markers.
TOP_K_CLUSTERS = 50

#: ``detail='brief'`` render caps (rendering, not retention — a truncated
#: sample re-asks at detail=full).
BRIEF_SAMPLE_CHARS = 400
BRIEF_FIRST_OCCURRENCE_CHARS = 4000

PHASE1_TRANSFORMS = ("error_cluster", "traceback_dedup")
PHASE2_TRANSFORMS = ("latency_transition", "anomaly", "correlation")

_ERROR_LEVELS = {"WARNING", "ERROR", "CRITICAL"}

_TB_HEAD = "Traceback (most recent call last):"
_FRAME_RE = re.compile(r'^\s+File "([^"]+)", line \d+, in (.+)$')
#: The closing ``ExcType: message`` line (or a bare ``KeyboardInterrupt``).
#: Dotted types (``socket.timeout``) included; prose like ``During handling
#: of the above exception…`` doesn't match (word boundary is a space).
_EXC_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_.]*)(?::|$)")

#: The fleet-standard ``%(asctime)s %(name)s %(levelname)s `` prefix. Stripped
#: before templating so the logger NAME (per-agent) can't split what is one
#: cross-agent cluster (design D8: the key is cross-agent).
_PREFIX_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?\s+\S+\s+"
    r"(?:DEBUG|INFO|WARNING|ERROR|CRITICAL)\s*"
)
#: Minimal documented masks (design D8), applied in this order — UUIDs first
#: (digit/hex masking would shred them), then hex runs that contain at least
#: one letter (an all-digit run is a number, not an id), then digit runs.
_UUID_RE = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
_HEX_RE = re.compile(r"\b(?=[0-9a-fA-F]*[a-fA-F])[0-9a-fA-F]{8,}\b")
_NUM_RE = re.compile(r"\d+")


def template_key(message: str) -> str:
    """Mask the variable data out of a log line → its cluster template."""
    body = _PREFIX_RE.sub("", message)
    body = _UUID_RE.sub("<uuid>", body)
    body = _HEX_RE.sub("<hex>", body)
    return _NUM_RE.sub("<n>", body)


# ---------------------------------------------------------------------------
# Traceback reassembly (design D8 — shared precondition for both transforms)
# ---------------------------------------------------------------------------


@dataclass
class TracebackEvent:
    agent_id: str
    ts: float
    exc_type: str
    frames: list[tuple[str, str]]
    lines: list[str]
    headline: str | None = None

    @property
    def traceback_hash(self) -> str:
        """Over the frame skeleton — ordered (basename, funcname) pairs + the
        exception TYPE. The message is excluded (variable data); line numbers
        are excluded (clusters must survive deploys)."""
        payload = json.dumps([*self.frames, self.exc_type])
        return hashlib.sha256(payload.encode()).hexdigest()[:16]

    def full_text(self) -> str:
        parts = ([self.headline] if self.headline else []) + self.lines
        return "\n".join(parts)


@dataclass
class _OpenTraceback:
    rows: list[dict[str, Any]] = field(default_factory=list)
    headline: dict[str, Any] | None = None


class TracebackReassembler:
    """Streaming per-agent state machine over id-ordered rows.

    ``push(row) -> (events, leftovers)``: completed :class:`TracebackEvent`\\ s
    plus the rows that are NOT part of any traceback (error clustering's
    input). A ``logger.exception()`` headline — the parsed W/E/C row
    immediately preceding the opener in its agent's sequence — is absorbed
    into the event and EXCLUDED from the leftovers, otherwise one incident
    double-counts as a traceback cluster and an error cluster (▸D2). A window
    boundary that slices a traceback leaves orphan rows, which fall through
    as leftovers — degradation, not loss.
    """

    def __init__(self) -> None:
        self._open: dict[str, _OpenTraceback] = {}
        # One held-back W/E/C row per agent: it's only a headline if the very
        # next row of the SAME agent opens a traceback.
        self._pending_headline: dict[str, dict[str, Any]] = {}

    def push(
        self, row: dict[str, Any]
    ) -> tuple[list[TracebackEvent], list[dict[str, Any]]]:
        agent = row.get("agent_id") or ""
        level = row.get("level")
        msg = row.get("message") or ""
        events: list[TracebackEvent] = []
        leftovers: list[dict[str, Any]] = []

        open_tb = self._open.get(agent)
        if open_tb is not None:
            if level is None and (msg[:1].isspace() or msg.startswith("File ")):
                open_tb.rows.append(row)  # frame / source line
                return events, leftovers
            if level is None and _EXC_RE.match(msg):
                open_tb.rows.append(row)
                del self._open[agent]
                events.append(self._close(agent, open_tb))
                return events, leftovers
            # Anything else while open (a parsed row interleaved, a blank
            # line, prose) — malformed or sliced: degrade to line clustering.
            leftovers.extend(self._dump(open_tb))
            del self._open[agent]
            # fall through: the current row is processed normally below

        if level is None and msg.startswith(_TB_HEAD):
            self._open[agent] = _OpenTraceback(
                rows=[row], headline=self._pending_headline.pop(agent, None)
            )
        elif level in _ERROR_LEVELS:
            prev = self._pending_headline.get(agent)
            if prev is not None:
                leftovers.append(prev)  # wasn't a headline after all
            self._pending_headline[agent] = row
        else:
            prev = self._pending_headline.pop(agent, None)
            if prev is not None:
                leftovers.append(prev)
            leftovers.append(row)
        return events, leftovers

    def flush(self) -> list[dict[str, Any]]:
        """End of window: open tracebacks are orphans, held headlines are
        ordinary rows — both fall through to line clustering."""
        leftovers: list[dict[str, Any]] = []
        for open_tb in self._open.values():
            leftovers.extend(self._dump(open_tb))
        leftovers.extend(self._pending_headline.values())
        self._open.clear()
        self._pending_headline.clear()
        return leftovers

    @staticmethod
    def _dump(open_tb: _OpenTraceback) -> list[dict[str, Any]]:
        """An open traceback degrading to leftovers must give BACK its
        absorbed headline — that ERROR row would otherwise vanish from
        error clustering exactly when the incident got sliced (codex P2:
        underreporting, not degradation)."""
        rows = [open_tb.headline] if open_tb.headline is not None else []
        return rows + open_tb.rows

    @staticmethod
    def _close(agent: str, open_tb: _OpenTraceback) -> TracebackEvent:
        frames = []
        for r in open_tb.rows:
            m = _FRAME_RE.match(r["message"] or "")
            if m:
                frames.append((os.path.basename(m.group(1)), m.group(2)))
        exc_line = open_tb.rows[-1]["message"]
        exc_type = _EXC_RE.match(exc_line).group(1)
        headline = open_tb.headline
        return TracebackEvent(
            agent_id=agent,
            # The headline's ts is PARSED from asctime; body rows carry
            # ingest-time fallbacks — prefer the real signal.
            ts=headline["ts"] if headline else open_tb.rows[0]["ts"],
            exc_type=exc_type,
            frames=frames,
            lines=[r["message"] for r in open_tb.rows],
            headline=headline["message"] if headline else None,
        )


# ---------------------------------------------------------------------------
# Folds
# ---------------------------------------------------------------------------


def _cap_clusters(
    clusters: list[dict[str, Any]], top_k: int
) -> tuple[list[dict[str, Any]], int, int]:
    """Top-K multis by count + up to K singletons (newest first — the 10×
    rule keeps singletons, the cap keeps a pathological window bounded).
    Returns (kept, omitted_clusters, omitted_singletons) — marked, not silent.
    """
    multi = sorted(
        (c for c in clusters if c["count"] > 1),
        key=lambda c: (-c["count"], -c["last_seen"]),
    )
    singles = sorted(
        (c for c in clusters if c["count"] == 1), key=lambda c: -c["last_seen"]
    )
    kept = multi[:top_k] + singles[:top_k]
    return kept, max(0, len(multi) - top_k), max(0, len(singles) - top_k)


class ErrorClusterFold:
    """Non-traceback W/E/C rows → template clusters (design D8)."""

    name = "error_cluster"

    def __init__(self, top_k: int = TOP_K_CLUSTERS) -> None:
        self.top_k = top_k
        self._clusters: dict[tuple[str, str], dict[str, Any]] = {}

    def push_row(self, row: dict[str, Any]) -> None:
        if row.get("level") not in _ERROR_LEVELS:
            return
        key = (row["level"], template_key(row["message"] or ""))
        c = self._clusters.get(key)
        if c is None:
            self._clusters[key] = {
                "level": key[0],
                "template": key[1],
                "count": 1,
                "first_seen": row["ts"],
                "last_seen": row["ts"],
                "agent_ids": {row["agent_id"]},
                "sample": row["message"],  # first occurrence, verbatim
            }
            return
        c["count"] += 1
        c["first_seen"] = min(c["first_seen"], row["ts"])
        c["last_seen"] = max(c["last_seen"], row["ts"])
        c["agent_ids"].add(row["agent_id"])

    def push_event(self, event: TracebackEvent) -> None:
        pass  # traceback rows (headline included) are the other fold's

    def finish(self) -> dict[str, Any]:
        clusters = [
            {**c, "agent_ids": sorted(c["agent_ids"])}
            for c in self._clusters.values()
        ]
        kept, om, os_ = _cap_clusters(clusters, self.top_k)
        return {"clusters": kept, "omitted_clusters": om, "omitted_singletons": os_}


class TracebackDedupFold:
    """Traceback events → hash clusters + verbatim first occurrences."""

    name = "traceback_dedup"

    def __init__(self, top_k: int = TOP_K_CLUSTERS) -> None:
        self.top_k = top_k
        self._clusters: dict[str, dict[str, Any]] = {}
        self._first_occurrences: dict[str, str] = {}

    def push_row(self, row: dict[str, Any]) -> None:
        pass

    def push_event(self, event: TracebackEvent) -> None:
        h = event.traceback_hash
        c = self._clusters.get(h)
        if c is None:
            self._clusters[h] = {
                "traceback_hash": h,
                "exc_type": event.exc_type,
                "count": 1,
                "first_seen": event.ts,
                "last_seen": event.ts,
                "agent_ids": {event.agent_id},
                # The exception line; the absorbed headline rides along (▸D2).
                "sample": event.lines[-1],
                "headline": event.headline,
            }
            # The 10×-outlier rule: the FIRST occurrence, verbatim.
            self._first_occurrences[h] = event.full_text()
            return
        c["count"] += 1
        c["first_seen"] = min(c["first_seen"], event.ts)
        c["last_seen"] = max(c["last_seen"], event.ts)
        c["agent_ids"].add(event.agent_id)

    def finish(self) -> dict[str, Any]:
        clusters = [
            {**c, "agent_ids": sorted(c["agent_ids"])}
            for c in self._clusters.values()
        ]
        kept, om, os_ = _cap_clusters(clusters, self.top_k)
        first = [
            {
                "traceback_hash": c["traceback_hash"],
                "text": self._first_occurrences[c["traceback_hash"]],
            }
            for c in kept
        ]
        return {
            "clusters": kept,
            "first_occurrences": first,
            "omitted_clusters": om,
            "omitted_singletons": os_,
        }


# ---------------------------------------------------------------------------
# Engine — one shared pass, per-transform isolation
# ---------------------------------------------------------------------------


class TransformEngine:
    """Fold every requested transform over one streaming pass (design D3/D4).

    A fold that throws is retired with an ``errors`` entry; the others keep
    returning populated. Phase-2 names and unknown names report themselves in
    ``errors`` up front — never an empty-but-plausible field.
    """

    def __init__(self, transforms: list[str], top_k: int = TOP_K_CLUSTERS):
        self.errors: list[dict[str, str]] = []
        self._folds: dict[str, Any] = {}
        self._reassembler: TracebackReassembler | None = TracebackReassembler()
        for t in transforms:
            if t == "error_cluster":
                self._folds[t] = ErrorClusterFold(top_k)
            elif t == "traceback_dedup":
                self._folds[t] = TracebackDedupFold(top_k)
            elif t in PHASE2_TRANSFORMS:
                self.errors.append(
                    {"transform": t, "error": "not implemented yet (L2 Phase 2)"}
                )
            else:
                self.errors.append({"transform": t, "error": "unknown transform"})

    def _retire(self, name: str, exc: Exception) -> None:
        self._folds.pop(name, None)
        self.errors.append({"transform": name, "error": f"{type(exc).__name__}: {exc}"})

    def push(self, row: dict[str, Any]) -> None:
        if self._reassembler is None:
            return
        try:
            events, leftovers = self._reassembler.push(row)
        except Exception as e:
            # The shared precondition died — BOTH transforms are unservable
            # (running error_cluster on un-reassembled rows would double-count
            # headlines). Honest failure over plausible output (design D4).
            self._reassembler = None
            for name in list(self._folds):
                self._retire(name, e)
            return
        self._dispatch(events, leftovers)

    def finish(self) -> tuple[dict[str, Any], list[dict[str, str]]]:
        if self._reassembler is not None:
            try:
                self._dispatch([], self._reassembler.flush())
            except Exception as e:
                for name in list(self._folds):
                    self._retire(name, e)
        results: dict[str, Any] = {}
        for name, fold in list(self._folds.items()):
            try:
                results[name] = fold.finish()
            except Exception as e:
                self._retire(name, e)
        return results, self.errors

    def _dispatch(
        self, events: list[TracebackEvent], leftovers: list[dict[str, Any]]
    ) -> None:
        for name, fold in list(self._folds.items()):
            try:
                for ev in events:
                    fold.push_event(ev)
                for r in leftovers:
                    fold.push_row(r)
            except Exception as e:
                self._retire(name, e)


# ---------------------------------------------------------------------------
# Detail rendering (gates RENDERING, not retention — design D7)
# ---------------------------------------------------------------------------


def _clip(text: str, cap: int) -> tuple[str, bool]:
    return (text[:cap], True) if len(text) > cap else (text, False)


def render_results(results: dict[str, Any], detail: str) -> dict[str, Any]:
    """``compact`` = hashes+counts only; ``brief`` = samples capped with
    truncation markers; ``full`` = verbatim. A caller seeing a truncated
    sample re-asks at detail=full or falls to the raw query."""
    if detail == "full":
        return results
    rendered: dict[str, Any] = {}
    for name, res in results.items():
        out = dict(res)
        if detail == "compact":
            # "Hashes+counts only" — the KEY stays: template is to an error
            # cluster what traceback_hash is to a traceback cluster; dropping
            # it would leave compact output with no identifier (Copilot).
            out["clusters"] = [
                {k: v for k, v in c.items() if k not in ("sample", "headline")}
                for c in res.get("clusters", [])
            ]
            if "first_occurrences" in res:
                out["first_occurrences"] = []
                out["first_occurrences_omitted"] = len(res["first_occurrences"])
        else:  # brief
            clusters = []
            for c in res.get("clusters", []):
                c = dict(c)
                for k in ("sample", "headline", "template"):
                    if c.get(k):
                        c[k], cut = _clip(c[k], BRIEF_SAMPLE_CHARS)
                        if cut:
                            c[f"{k}_truncated"] = True
                clusters.append(c)
            out["clusters"] = clusters
            if "first_occurrences" in res:
                first = []
                for f in res["first_occurrences"]:
                    text, cut = _clip(f["text"], BRIEF_FIRST_OCCURRENCE_CHARS)
                    first.append({**f, "text": text, "truncated": cut})
                out["first_occurrences"] = first
        rendered[name] = out
    return rendered
