"""The budget applies to the serialized, model-facing JSON, not raw text."""

import json

import pytest

from bus.response_envelope import (
    BUDGET_ERROR,
    MIN_ARTIFACT_BYTES,
    ResponseBudget,
    dumps_artifact_ref,
    dumps_inline,
    dumps_request_error,
    extract_response_budget,
    serialize_result,
)


@pytest.mark.parametrize("value", [
    {"nested": [{"summary": "one copy"}]}, ["one copy"], None, {}, [],
    "one copy\nsecond line",
])
def test_inline_preserves_payload_once(value):
    encoded, _ = serialize_result(value)
    wire = dumps_inline(encoded, ResponseBudget())
    assert json.loads(wire) == {"ok": True, "status": "ok", "content": value}
    if "one copy" in encoded:
        assert wire.count("one copy") == 1


@pytest.mark.parametrize("value", ['🌍\\"\\\n' * 32, {"nested": ['🌍\\"\\\n' * 32]}])
def test_encoded_inline_boundary_counts_escapes_and_wrapper(value):
    encoded, _ = serialize_result(value)
    wire = dumps_inline(encoded, ResponseBudget())
    size = len(wire.encode("utf-8"))
    assert size > len(str(value).encode("utf-8"))
    assert json.loads(wire)["content"] == value
    assert dumps_inline(encoded, ResponseBudget(size)) == wire
    assert dumps_inline(encoded, ResponseBudget(size - 1)) is None
    assert dumps_inline(encoded, ResponseBudget(1)) is None


def test_artifact_ref_must_fit_in_full():
    artifact = "art_ee11c6bcad60"
    budget = ResponseBudget(MIN_ARTIFACT_BYTES)
    wire = dumps_artifact_ref(artifact, budget=budget)
    assert len(wire.encode("utf-8")) == budget.max_chars
    assert json.loads(wire)["refs"] == [{"type": "artifact", "id": artifact}]
    assert wire.count(artifact) == 1
    assert dumps_artifact_ref(artifact + "1", budget=budget) == BUDGET_ERROR
    assert dumps_artifact_ref('art_\\"', budget=budget) is None


def test_request_error_prioritizes_trace_over_escape_heavy_message():
    data = {"error": '🌍\\"\\\n' * 10, "trace_id": "trace-abc123",
            "timed_out": True, "timeout_s": 60.0}
    wire = dumps_request_error(data, budget=ResponseBudget(100))
    assert len(wire.encode("utf-8")) <= 100
    assert json.loads(wire) == {
        "error": "timeout", "timed_out": True, "timeout_s": 60.0, "trace_id": "trace-abc123",
    }
    assert dumps_request_error(data, budget=ResponseBudget(19)) == '{"error":"timeout"}'
    assert dumps_request_error(data, budget=ResponseBudget(18)) == BUDGET_ERROR
    assert dumps_request_error(data, budget=ResponseBudget(2)) == BUDGET_ERROR
    assert json.loads(dumps_request_error({"error": "agent unreachable"})) == {
        "error": "request_failed", "message": "agent unreachable",
    }


@pytest.mark.parametrize(("raw", "high", "expected"), [
    (64000, True, 64000), (64000, "true", 16000), (64000, 1, 16000),
    ("120", False, 120), (0, False, 1), (False, False, 8000),
    (1.5, False, 8000), (float("inf"), False, 8000), ("1_000", False, 8000),
])
def test_budget_controls_only_accept_supported_types(raw, high, expected):
    args = {"_response_budget_chars": raw, "_allow_high_detail": high, "query": "q"}
    assert extract_response_budget(args) == ResponseBudget(expected, high is True)
    assert args == {"query": "q"}
