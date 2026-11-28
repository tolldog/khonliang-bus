"""Bounded response envelopes for MCP-facing bus tools.

The bus should be a context firewall: helpers may produce large logs, diffs,
or analysis, but MCP callers should receive a small decision-grade envelope
plus artifact references for raw material.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from typing import Any


DEFAULT_INLINE_CHARS = 8000
HARD_INLINE_CHARS = 16000
HIGH_DETAIL_INLINE_CHARS = 64000

# Fixed rejection frame for a requested budget below the protocol minimum.
# It contains no caller data and is the only response allowed over such a cap.
BUDGET_ERROR = '{"error":"budget"}'
MIN_RESPONSE_BYTES = len(BUDGET_ERROR)
_INLINE_PREFIX = '{"ok":true,"status":"ok","content":'
_ARTIFACT_ID = re.compile(r"art_[A-Za-z0-9_-]+")


@dataclass(frozen=True)
class ResponseBudget:
    """Limit on the complete ASCII JSON text, in both characters and bytes."""

    max_chars: int = DEFAULT_INLINE_CHARS
    high_detail: bool = False


def extract_response_budget(args: dict[str, Any]) -> ResponseBudget:
    """Pop bus-only response controls from tool args.

    Agent skills can keep their own ``detail`` semantics. These underscore
    fields are consumed by the bus adapter and are not forwarded to agents.
    """
    high_detail = args.pop("_allow_high_detail", False) is True
    raw_budget = args.pop("_response_budget_chars", DEFAULT_INLINE_CHARS)
    ceiling = HIGH_DETAIL_INLINE_CHARS if high_detail else HARD_INLINE_CHARS
    max_chars = DEFAULT_INLINE_CHARS
    if type(raw_budget) is int:
        max_chars = raw_budget
    elif isinstance(raw_budget, str) and re.fullmatch(r"[+-]?[0-9]+", raw_budget.strip()):
        try:
            max_chars = int(raw_budget)
        except ValueError:
            pass
    return ResponseBudget(max_chars=max(1, min(max_chars, ceiling)), high_detail=high_detail)


def _dumps(value: Any) -> str:
    # ASCII JSON lets us count bytes without encoding a second copy.
    return json.dumps(value, separators=(",", ":"), allow_nan=False)


def serialize_result(value: Any) -> tuple[str, str]:
    """Encode the result once; reuse structured JSON as the artifact body."""
    return _dumps(value), "text/plain" if isinstance(value, str) else "application/json"


def dumps_inline(encoded: str, budget: ResponseBudget) -> str | None:
    """Embed an already serialized JSON value as content if the envelope fits."""
    if len(_INLINE_PREFIX) + len(encoded) + 1 <= budget.max_chars:
        return _INLINE_PREFIX + encoded + "}"
    return None


def _artifact_wire(artifact_id: str) -> str:
    return _dumps({
        "ok": True, "status": "artifact", "omitted": True,
        "refs": [{"type": "artifact", "id": artifact_id}],
    })


# Both backends allocate new IDs with this shape. Don't write an artifact when
# there is no room to communicate even the generated ID.
MIN_ARTIFACT_BYTES = len(_artifact_wire("art_000000000000"))


def dumps_artifact_ref(artifact_id: object, *, budget: ResponseBudget) -> str | None:
    """Render a confirmed ID only; never copy arbitrary backend metadata."""
    if not isinstance(artifact_id, str):
        return None
    if len(artifact_id) > budget.max_chars:
        return BUDGET_ERROR
    if not _ARTIFACT_ID.fullmatch(artifact_id):
        return None
    wire = _artifact_wire(artifact_id)
    return wire if len(wire) <= budget.max_chars else BUDGET_ERROR


def dumps_error(code: str, *, budget: ResponseBudget = ResponseBudget()) -> str:
    """Render a local typed error code, never raw input or transport exceptions."""
    wire = _dumps({"error": code})
    return wire if len(wire) <= budget.max_chars else BUDGET_ERROR


def dumps_request_error(result: object, *, budget: ResponseBudget = ResponseBudget()) -> str:
    """Fit typed request status first, adding diagnostics only if they fit."""
    if not isinstance(result, dict):
        return dumps_error("request_failed", budget=budget)
    timed_out = result.get("timed_out") is True
    code = "timeout" if timed_out else "request_failed"
    fields: dict[str, Any] = {"error": code}
    wire = dumps_error(code, budget=budget)
    if wire == BUDGET_ERROR:
        return wire

    timeout = result.get("timeout_s")
    trace_id = result.get("trace_id")
    message = result.get("error")
    if timed_out:
        fields["timed_out"] = True
        if (
            (type(timeout) is float and math.isfinite(timeout))
            or (type(timeout) is int and timeout.bit_length() < 64)
        ):
            fields["timeout_s"] = timeout
    if isinstance(trace_id, str) and len(trace_id) <= budget.max_chars:
        fields["trace_id"] = trace_id
    if isinstance(message, str) and len(message) <= budget.max_chars:
        fields["message"] = message
    for field in ("message", "timeout_s", "trace_id", "timed_out"):
        candidate = _dumps(fields)
        if len(candidate) <= budget.max_chars:
            return candidate
        fields.pop(field, None)
    return wire


def dumps_storage_failure(code: str, result: Any, *, budget: ResponseBudget) -> str:
    """Return explicit failure, with an optional escaped plain-text prefix."""
    wire = _dumps({"error": code, "truncated": True})
    if len(wire) > budget.max_chars:
        return dumps_error(code, budget=budget)
    if not isinstance(result, str):
        return wire

    prefix = wire[:-1] + ',"excerpt":'
    room = budget.max_chars - len(prefix) - 1  # closing brace
    lo, hi = 1, min(len(result), room - 2)
    while lo <= hi:
        mid = (lo + hi) // 2
        if len(_dumps(result[:mid])) <= room:
            lo = mid + 1
        else:
            hi = mid - 1
    return prefix + _dumps(result[:hi]) + "}" if hi > 0 else wire
