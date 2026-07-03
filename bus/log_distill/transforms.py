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

#: latency_transition's duration-line CONTRACT (design D9): no fleet agent
#: logs a parseable duration today (verified — no ms/elapsed/latency-shaped
#: logger calls anywhere in bus/), so this transform ships correct but
#: dormant. Defining the contract now, even unused, IS the deliverable: a
#: future L0 logging follow-up emits ``skill=<name> duration_ms=<float>``
#: key=value tokens and this regex lights up unchanged. Key=value keeps
#: false-positive risk low against ordinary prose (a bare "30ms" in a
#: sentence won't match — an explicit key is required).
_DURATION_RE = re.compile(
    r"\bskill=(?P<skill>\S+).*?\bduration_ms=(?P<ms>\d+(?:\.\d+)?)"
)

#: correlation's ▸D5 reconnect/registration markers — the exact substrings
#: L1/L2's own agent.py logs at WS session boundaries (verified against
#: bus/log_agent/agent.py and bus/log_distill/agent.py). Best-effort textual
#: matching: only agents that happen to log in this shape are covered
#: (▸D5 — scoped to signals actually derivable from tailed log lines).
_RECONNECT_MARKERS = ("registered (bus=", "reconnecting in")

#: Minimum minute-buckets before a mean/stddev is meaningful — below this,
#: sigma is undefined/degenerate and would either divide by zero or flag
#: ordinary noise as an excursion.
_MIN_ANOMALY_BUCKETS = 3
#: Default excursion threshold: k standard deviations above the mean.
_ANOMALY_K = 3.0
#: Cap on raw rows attached to one excursion (FR: don't aggregate away, but
#: an unbounded bucket dump would defeat "distill is acceleration").
_ANOMALY_RAW_SAMPLE_CAP = 20
#: Bound on how many zero-rate buckets AnomalyFold will backfill across one
#: agent's active span (~14 days of minutes) — protects against an
#: adversarial/misconfigured window (rows years apart) materializing an
#: unbounded dict; beyond this, that agent's stats stay sparse (pre-fix
#: behavior) rather than gap-filled.
_MAX_ANOMALY_BUCKET_SPAN = 20_000
#: Absolute per-(agent, 60s-bucket) error count that counts as a "spike" for
#: correlation's own error-signal (▸D5 — computed INSIDE this fold, never
#: read from error_cluster's output; folds stay isolated per D4).
_CORRELATION_ERROR_SPIKE_THRESHOLD = 2
#: Minimum samples per side before a before/after p95 split is meaningful.
_MIN_LATENCY_SAMPLES_PER_SIDE = 2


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
# Phase-2 transforms (design D9): statistical, deterministic, token-free.
# ---------------------------------------------------------------------------


class NoSignalError(Exception):
    """Raised by a fold's ``finish()`` when the window carries NONE of the
    signal that transform depends on — reported in ``errors[]`` verbatim,
    never an empty-but-plausible field (design D9). Distinct from "the fold
    ran and legitimately found nothing," which returns an empty result."""


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, int(round(p * (len(s) - 1))))]


class LatencyTransitionFold:
    """Per-skill before/after p95 split over the window (design D9).

    Dormant until agents log the duration-line contract (``skill=<name> ...
    duration_ms=<float>`` — see ``_DURATION_RE``); that dependency is
    honest — zero parsable durations in the window raises
    :class:`NoSignalError` rather than returning an empty-but-plausible
    ``transitions`` list. A skill with SOME durations but too few for a
    meaningful split is just absent from the output — not a global
    no-signal (other skills may still qualify).
    """

    name = "latency_transition"

    def __init__(self, top_k: int = TOP_K_CLUSTERS) -> None:
        self.top_k = top_k
        self._samples: dict[str, list[tuple[float, float]]] = {}

    def push_row(self, row: dict[str, Any]) -> None:
        m = _DURATION_RE.search(row.get("message") or "")
        if not m:
            return
        self._samples.setdefault(m.group("skill"), []).append(
            (row["ts"], float(m.group("ms")))
        )

    def push_event(self, event: TracebackEvent) -> None:
        pass  # tracebacks aren't duration lines

    def finish(self) -> dict[str, Any]:
        if not self._samples:
            raise NoSignalError("no duration signal in window")
        transitions = []
        for skill, samples in self._samples.items():
            if len(samples) < 2 * _MIN_LATENCY_SAMPLES_PER_SIDE:
                continue  # too few for THIS skill — not a global no-signal
            samples.sort(key=lambda s: s[0])
            mid = len(samples) // 2
            before = [ms for _, ms in samples[:mid]]
            after = [ms for _, ms in samples[mid:]]
            before_p95 = _percentile(before, 0.95)
            after_p95 = _percentile(after, 0.95)
            doubled = after_p95 >= 2 * before_p95 if before_p95 > 0 else after_p95 > 0
            floor_jump = min(after) > max(before)
            if doubled or floor_jump:
                transitions.append({
                    "skill": skill,
                    "before_p95_ms": before_p95,
                    "after_p95_ms": after_p95,
                    "t": samples[mid][0],
                })
        transitions.sort(key=lambda t: -(t["after_p95_ms"] - t["before_p95_ms"]))
        kept = transitions[: self.top_k]
        return {
            "transitions": kept,
            "omitted_transitions": max(0, len(transitions) - self.top_k),
        }


class AnomalyFold:
    """Per-agent line-rate / error-rate envelopes over minute buckets
    (design D9): rolling mean ± kσ; an excursion carries its raw payload
    (FR — never aggregated away, capped at ``_ANOMALY_RAW_SAMPLE_CAP``).
    Requires ``_MIN_ANOMALY_BUCKETS`` per agent for mean/stddev to be
    meaningful — an agent below that is simply absent from the output
    (other agents may still qualify); :class:`NoSignalError` fires only
    when NO agent in the window ever reaches the minimum. Quiet minutes
    within an agent's active span are backfilled as zero-rate buckets in
    ``finish()`` — a sparse "only buckets with rows" dict would both
    undercount toward the minimum and bias mean/stddev toward the active
    buckets only.
    """

    name = "anomaly"

    def __init__(self, top_k: int = TOP_K_CLUSTERS) -> None:
        self.top_k = top_k
        # (agent, minute_bucket) -> {"total", "errors", "sample"}
        self._buckets: dict[tuple[str, int], dict[str, Any]] = {}

    def _bump(self, agent: str, ts: float, is_error: bool, raw: str) -> None:
        key = (agent, int(ts // 60))
        b = self._buckets.setdefault(key, {"total": 0, "errors": 0, "sample": []})
        b["total"] += 1
        if is_error:
            b["errors"] += 1
        if len(b["sample"]) < _ANOMALY_RAW_SAMPLE_CAP:
            b["sample"].append(raw)

    def push_row(self, row: dict[str, Any]) -> None:
        self._bump(
            row.get("agent_id") or "", row["ts"],
            row.get("level") in _ERROR_LEVELS, row["message"],
        )

    def push_event(self, event: TracebackEvent) -> None:
        # A traceback is one error occurrence for rate purposes. No
        # double-count risk: an absorbed headline is consumed straight into
        # the event by the reassembler and NEVER reaches push_row (only a
        # headline that fails to absorb — no traceback follows — becomes a
        # leftover row, and then there's no event for it either).
        self._bump(event.agent_id, event.ts, True, event.lines[-1])

    def _excursions(self, per_agent: dict[int, dict], metric: str) -> list[dict]:
        buckets = sorted(per_agent)
        if len(buckets) < _MIN_ANOMALY_BUCKETS:
            return []
        values = [per_agent[b][metric] for b in buckets]
        mean = sum(values) / len(values)
        stddev = (sum((v - mean) ** 2 for v in values) / len(values)) ** 0.5
        if stddev == 0:
            return []  # perfectly flat — nothing to flag against
        return [
            {
                "bucket_start_ts": b * 60, "metric": metric, "value": v,
                "mean": mean, "stddev": stddev,
                "raw_sample": per_agent[b]["sample"],
            }
            for b, v in zip(buckets, values) if v > mean + _ANOMALY_K * stddev
        ]

    def finish(self) -> dict[str, Any]:
        if not self._buckets:
            raise NoSignalError("no rows in window for anomaly detection")
        by_agent: dict[str, dict[int, dict]] = {}
        for (agent, bucket), b in self._buckets.items():
            by_agent.setdefault(agent, {})[bucket] = {
                "line_rate": b["total"], "error_rate": b["errors"], "sample": b["sample"],
            }
        # Materialize zero-rate buckets across each agent's OWN active span
        # (its first to last bucket) — a sparse dict only holding buckets
        # that had rows silently treats "quiet minute" as "doesn't exist,"
        # which both undercounts toward the min-bucket floor (one line at
        # minute 0 + a burst at minute 10 looks like 2 buckets, not 11) and
        # biases mean/stddev toward the active buckets only (Copilot P2).
        # Bounded: an adversarial/misconfigured span (rows years apart)
        # skips backfill for that agent rather than materializing an
        # unbounded dict — falls back to the pre-fix sparse behavior, not a
        # regression, just not gap-filled.
        for agent, per_agent in by_agent.items():
            lo, hi = min(per_agent), max(per_agent)
            if hi - lo + 1 <= _MAX_ANOMALY_BUCKET_SPAN:
                for b in range(lo, hi + 1):
                    per_agent.setdefault(b, {"line_rate": 0, "error_rate": 0, "sample": []})
        if all(len(pa) < _MIN_ANOMALY_BUCKETS for pa in by_agent.values()):
            raise NoSignalError(
                f"window too short for anomaly detection "
                f"(<{_MIN_ANOMALY_BUCKETS} minute buckets per agent)"
            )
        anomalies = [
            {"agent": agent, **exc}
            for agent, per_agent in by_agent.items()
            for metric in ("line_rate", "error_rate")
            for exc in self._excursions(per_agent, metric)
        ]
        anomalies.sort(key=lambda a: -(a["value"] - a["mean"]))
        kept = anomalies[: self.top_k]
        return {
            "anomalies": kept,
            "omitted_anomalies": max(0, len(anomalies) - self.top_k),
        }


class CorrelationFold:
    """Cross-agent coincidence over 60s bins (design D9, ▸D5): notable
    events = per-agent error-rate spikes (computed HERE, never read from
    ``error_cluster``'s output — folds stay isolated per D4) plus textual
    reconnect/registration markers (``_RECONNECT_MARKERS``). Coincidence
    only, never causation (FR). Two structural no-signal cases, both
    :class:`NoSignalError`, distinct from "ran fine, found zero
    coincidences" (an empty list): fewer than 2 agents in the window, or
    2+ agents but literally no notable events (no spikes, no reconnects)
    anywhere to even attempt correlating (Copilot P2 — the prior version
    conflated this with "events existed but never coincided").
    """

    name = "correlation"

    def __init__(self, top_k: int = TOP_K_CLUSTERS) -> None:
        self.top_k = top_k
        # (agent, minute_bucket) -> {"errors", "reconnect"}
        self._buckets: dict[tuple[str, int], dict[str, Any]] = {}
        self._agents_seen: set[str] = set()

    def _touch(self, agent: str, ts: float) -> dict[str, Any]:
        self._agents_seen.add(agent)
        return self._buckets.setdefault(
            (agent, int(ts // 60)), {"errors": 0, "reconnect": False}
        )

    def push_row(self, row: dict[str, Any]) -> None:
        b = self._touch(row.get("agent_id") or "", row["ts"])
        if row.get("level") in _ERROR_LEVELS:
            b["errors"] += 1
        msg = (row.get("message") or "").lower()
        if any(marker in msg for marker in _RECONNECT_MARKERS):
            b["reconnect"] = True

    def push_event(self, event: TracebackEvent) -> None:
        self._touch(event.agent_id, event.ts)["errors"] += 1

    def finish(self) -> dict[str, Any]:
        if len(self._agents_seen) < 2:
            raise NoSignalError("fewer than 2 agents in window — no cross-agent signal")
        bucket_events: dict[int, dict[str, set[str]]] = {}
        for (agent, bucket), b in self._buckets.items():
            events: set[str] = set()
            if b["errors"] >= _CORRELATION_ERROR_SPIKE_THRESHOLD:
                events.add("error_spike")
            if b["reconnect"]:
                events.add("reconnect")
            if events:
                bucket_events.setdefault(bucket, {})[agent] = events
        if not bucket_events:
            # 2+ agents present, but nothing notable ever happened — there is
            # NOTHING to attempt correlating, structurally different from
            # "notable events existed on different agents/times and never
            # coincided" (which legitimately returns an empty list below).
            raise NoSignalError(
                "no notable events (error spikes / reconnects) in window to correlate"
            )
        pairs: dict[tuple[str, str], dict[str, Any]] = {}
        for bucket, agents in bucket_events.items():
            names = sorted(agents)
            for i in range(len(names)):
                for j in range(i + 1, len(names)):
                    entry = pairs.setdefault(
                        (names[i], names[j]), {"count": 0, "last_t": 0.0}
                    )
                    entry["count"] += 1
                    entry["last_t"] = max(entry["last_t"], bucket * 60)
        correlations = [
            {
                "a": a, "b": b_, "count": v["count"], "t": v["last_t"],
                "note": "coincident notable events (error spike / reconnect) "
                        "— coincidence only, no causation implied",
            }
            for (a, b_), v in pairs.items()
        ]
        correlations.sort(key=lambda c: -c["count"])
        kept = correlations[: self.top_k]
        return {
            "correlations": kept,
            "omitted_correlations": max(0, len(correlations) - self.top_k),
        }


_FOLD_CLASSES: dict[str, type] = {
    "error_cluster": ErrorClusterFold,
    "traceback_dedup": TracebackDedupFold,
    "latency_transition": LatencyTransitionFold,
    "anomaly": AnomalyFold,
    "correlation": CorrelationFold,
}

ALL_TRANSFORMS = PHASE1_TRANSFORMS + PHASE2_TRANSFORMS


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
            cls = _FOLD_CLASSES.get(t)
            if cls is not None:
                self._folds[t] = cls(top_k)
            else:
                self.errors.append({"transform": t, "error": "unknown transform"})

    def _retire(self, name: str, exc: Exception) -> None:
        self._folds.pop(name, None)
        # NoSignalError's message IS the honest-no-signal contract text
        # (design D9, e.g. "no duration signal in window") — verbatim, no
        # exception-class prefix muddying it for callers that pattern-match.
        msg = str(exc) if isinstance(exc, NoSignalError) else f"{type(exc).__name__}: {exc}"
        self.errors.append({"transform": name, "error": msg})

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


def _render_clusters(res: dict[str, Any], detail: str) -> dict[str, Any]:
    """error_cluster / traceback_dedup shape: ``clusters`` (+ optionally
    ``first_occurrences``)."""
    out: dict[str, Any] = {}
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
    return out


def _render_anomalies(anomalies: list[dict[str, Any]], detail: str) -> list[dict[str, Any]]:
    """anomaly shape: each entry carries ``raw_sample`` (the FR's "don't
    aggregate away" payload) — capped/dropped per detail, same discipline
    as cluster samples, just a list instead of a string."""
    out = []
    for a in anomalies:
        a = dict(a)
        sample = a.get("raw_sample", [])
        if detail == "compact":
            a.pop("raw_sample", None)
            a["raw_sample_omitted"] = len(sample)
        else:  # brief
            capped = sample[:5]
            a["raw_sample"] = capped
            if len(capped) < len(sample):
                a["raw_sample_truncated"] = True
        out.append(a)
    return out


def render_results(results: dict[str, Any], detail: str) -> dict[str, Any]:
    """``compact`` = hashes+counts only; ``brief`` = samples capped with
    truncation markers; ``full`` = verbatim. A caller seeing a truncated
    sample re-asks at detail=full or falls to the raw query.

    Shape-dispatched on which keys a result actually carries — a Phase-2
    result (transitions/correlations/anomalies) does NOT get a spurious
    ``"clusters": []`` bolted on just because compact/brief always touch
    ``clusters`` for the Phase-1 shape.
    """
    if detail == "full":
        return results
    rendered: dict[str, Any] = {}
    for name, res in results.items():
        out = dict(res)
        if "clusters" in res:
            out.update(_render_clusters(res, detail))
        if "anomalies" in res:
            out["anomalies"] = _render_anomalies(res["anomalies"], detail)
        # transitions / correlations carry only small numeric/id fields —
        # no text blob to cap, pass through as-is at every detail level.
        rendered[name] = out
    return rendered
