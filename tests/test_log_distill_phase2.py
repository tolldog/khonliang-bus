"""L2 distill Phase 2 (fr_khonliang-bus_331fadc8 PR 2, docs/log-agent-design.md).

Covers: the three Phase-2 folds (latency_transition, anomaly, correlation —
design D9) including their honest no-signal contracts (NoSignalError vs a
legitimate empty result), render_results' shape-dispatch (a Phase-2 result
must not get a spurious Phase-1 "clusters" key bolted on), the engine
running all five transforms together, and bus_diagnose's D10 enrichment
(verdict path structurally untouched; recommendation-only, best-effort).
"""

from __future__ import annotations

import asyncio
import time

import pytest
from fastapi.testclient import TestClient

from bus.log_distill import transforms as tf
from bus.server import create_app


def _row(msg: str, *, id: int, agent: str = "a1", ts: float = 1000.0, level: str | None = None):
    return {"id": id, "ts": ts, "agent_id": agent, "level": level, "message": msg}


def _push_all(fold, rows):
    for r in rows:
        fold.push_row(r)
    return fold


# ---------------------------------------------------------------------------
# LatencyTransitionFold
# ---------------------------------------------------------------------------


def _dur_row(id: int, skill: str, ms: float, ts: float, agent: str = "a1"):
    return _row(f"skill={skill} duration_ms={ms}", id=id, agent=agent, ts=ts, level="INFO")


def test_latency_transition_no_duration_lines_raises_no_signal():
    fold = tf.LatencyTransitionFold()
    _push_all(fold, [_row("plain line", id=1), _row("another", id=2)])
    with pytest.raises(tf.NoSignalError, match="no duration signal in window"):
        fold.finish()


def test_latency_transition_detects_doubling():
    fold = tf.LatencyTransitionFold()
    rows = [_dur_row(i, "search", 100.0, float(i)) for i in range(4)]
    rows += [_dur_row(i + 4, "search", 250.0, float(i + 4)) for i in range(4)]
    _push_all(fold, rows)
    out = fold.finish()
    assert len(out["transitions"]) == 1
    t = out["transitions"][0]
    assert t["skill"] == "search" and t["before_p95_ms"] == 100.0 and t["after_p95_ms"] == 250.0


def test_latency_transition_floor_jump_without_doubling():
    """min(after) > max(before) alone is a transition even without a 2x p95
    jump (design D9: "flag when p95 doubles OR floor jumps")."""
    fold = tf.LatencyTransitionFold()
    rows = [_dur_row(i, "s", 100.0 + i, float(i)) for i in range(4)]        # 100..103
    rows += [_dur_row(i + 4, "s", 140.0 + i, float(i + 4)) for i in range(4)]  # 140..143
    _push_all(fold, rows)
    out = fold.finish()
    assert len(out["transitions"]) == 1  # after_p95 (~143) < 2*before_p95 (~206) but floor jumped


def test_latency_transition_insufficient_samples_for_one_skill_not_global_no_signal():
    fold = tf.LatencyTransitionFold()
    rows = [_dur_row(i, "hot", 100.0, float(i)) for i in range(4)]
    rows += [_dur_row(i + 4, "hot", 300.0, float(i + 4)) for i in range(4)]
    rows.append(_dur_row(99, "cold", 50.0, 50.0))  # only 1 sample — can't split
    _push_all(fold, rows)
    out = fold.finish()  # no NoSignalError — "hot" has signal
    assert {t["skill"] for t in out["transitions"]} == {"hot"}


def test_latency_transition_top_k_cap_marks_omission():
    fold = tf.LatencyTransitionFold(top_k=1)
    rows = []
    for s in range(3):
        skill = f"skill{s}"
        rows += [_dur_row(s * 10 + i, skill, 100.0, float(s * 10 + i)) for i in range(2)]
        rows += [_dur_row(s * 10 + i + 2, skill, 300.0 + s, float(s * 10 + i + 2)) for i in range(2)]
    fold2 = tf.LatencyTransitionFold(top_k=1)
    _push_all(fold2, rows)
    out = fold2.finish()
    assert len(out["transitions"]) == 1
    assert out["omitted_transitions"] == 2


# ---------------------------------------------------------------------------
# AnomalyFold
# ---------------------------------------------------------------------------


def test_anomaly_empty_window_raises_no_signal():
    fold = tf.AnomalyFold()
    with pytest.raises(tf.NoSignalError, match="no rows in window"):
        fold.finish()


def test_anomaly_too_few_buckets_raises_no_signal():
    fold = tf.AnomalyFold()
    _push_all(fold, [_row("x", id=1, ts=0.0), _row("y", id=2, ts=61.0)])  # 2 buckets < 3
    with pytest.raises(tf.NoSignalError, match="window too short"):
        fold.finish()


def test_anomaly_flat_rate_no_excursions():
    fold = tf.AnomalyFold()
    rows = [_row(f"m{i}", id=i, ts=float(i * 60)) for i in range(5)]  # 1 line/bucket x5
    _push_all(fold, rows)
    out = fold.finish()
    assert out["anomalies"] == []  # stddev==0 — nothing to flag against


#: AnomalyFold's mean/stddev are computed OVER ALL buckets INCLUDING the
#: spike itself (population stats, no leave-one-out) — an outlier inflates
#: its own threshold. Asymptotically (X -> large), excursion requires
#: n > 1 + 3*sqrt(n-1), which only holds from n=11 buckets up regardless of
#: how large the spike is. Tests below use >=15 buckets with a spike an
#: order of magnitude above baseline for a comfortable, non-flaky margin.
def _spiked_rows(*, baseline_buckets: int, spike_n: int, agent: str = "a1",
                  level: str | None = None, start_id: int = 0, spike_bucket: int | None = None):
    spike_bucket = baseline_buckets if spike_bucket is None else spike_bucket
    rows, idc = [], start_id
    for b in range(baseline_buckets):
        if b == spike_bucket:
            continue
        rows.append(_row(f"m{idc}", id=idc, ts=float(b * 60 + 30), agent=agent))
        idc += 1
    for k in range(spike_n):
        rows.append(_row(f"s{idc}", id=idc, ts=float(spike_bucket * 60 + k % 59), agent=agent, level=level))
        idc += 1
    return rows, idc


def test_anomaly_detects_line_rate_excursion_with_raw_sample():
    fold = tf.AnomalyFold()
    rows, _ = _spiked_rows(baseline_buckets=15, spike_n=60, spike_bucket=7)
    _push_all(fold, rows)
    out = fold.finish()
    line_rate = [a for a in out["anomalies"] if a["metric"] == "line_rate"]
    assert len(line_rate) == 1
    a = line_rate[0]
    assert a["value"] == 60 and a["agent"] == "a1" and a["bucket_start_ts"] == 7 * 60
    assert 0 < len(a["raw_sample"]) <= tf._ANOMALY_RAW_SAMPLE_CAP


def test_anomaly_error_rate_excursion_via_traceback_event():
    fold = tf.AnomalyFold()
    rows, idc = _spiked_rows(baseline_buckets=15, spike_n=0, spike_bucket=7)
    _push_all(fold, rows)  # 14 quiet buckets, all level=None (0 errors)
    for k in range(60):
        fold.push_event(tf.TracebackEvent(
            agent_id="a1", ts=7 * 60 + (k % 59), exc_type="ValueError", frames=[],
            lines=[f"ValueError: {k}"],
        ))
    out = fold.finish()
    error_rate = [a for a in out["anomalies"] if a["metric"] == "error_rate"]
    assert len(error_rate) == 1 and error_rate[0]["bucket_start_ts"] == 7 * 60


def test_anomaly_raw_sample_capped_at_max():
    fold = tf.AnomalyFold()
    rows, _ = _spiked_rows(
        baseline_buckets=15, spike_n=tf._ANOMALY_RAW_SAMPLE_CAP + 30, spike_bucket=7
    )
    _push_all(fold, rows)
    out = fold.finish()
    spike = [a for a in out["anomalies"] if a["metric"] == "line_rate"][0]
    assert len(spike["raw_sample"]) == tf._ANOMALY_RAW_SAMPLE_CAP


def test_anomaly_one_agent_undersampled_does_not_block_qualifying_agent():
    fold = tf.AnomalyFold()
    _push_all(fold, [_row("x", id=1, ts=0.0, agent="short")])  # 1 bucket only
    for bucket in range(4):
        fold.push_row(_row(f"y{bucket}", id=100 + bucket, ts=float(bucket * 60), agent="long"))
    out = fold.finish()  # no NoSignalError — "long" qualifies
    assert out == {"anomalies": [], "omitted_anomalies": 0}  # flat rate, no excursion


def test_anomaly_backfills_quiet_minutes_within_active_span():
    """Copilot P2: one baseline line at minute 0 + a burst at minute 10
    materialized only 2 raw buckets pre-fix — below _MIN_ANOMALY_BUCKETS
    (3), wrongly reporting "window too short" despite an 11-minute active
    span. Gap-filling the 9 quiet minutes in between must both clear the
    minimum AND make the burst a real statistical excursion against a
    correctly-sized (mostly-zero) baseline."""
    fold = tf.AnomalyFold()
    fold.push_row(_row("baseline", id=1, ts=0.0))
    for k in range(60):
        fold.push_row(_row(f"burst{k}", id=100 + k, ts=10 * 60.0 + (k % 59)))
    out = fold.finish()  # would have raised NoSignalError pre-fix (2 raw buckets)
    line_rate = [a for a in out["anomalies"] if a["metric"] == "line_rate"]
    assert len(line_rate) == 1 and line_rate[0]["bucket_start_ts"] == 10 * 60
    assert line_rate[0]["value"] == 60


def test_anomaly_backfill_is_bounded_for_extreme_spans(monkeypatch):
    """A pathological span (rows years apart) must not materialize an
    unbounded dict — skip backfill for that agent past the cap rather than
    OOM; falls back to the pre-fix sparse (not gap-filled) behavior."""
    monkeypatch.setattr(tf, "_MAX_ANOMALY_BUCKET_SPAN", 5)
    fold = tf.AnomalyFold()
    fold.push_row(_row("a", id=1, ts=0.0))
    fold.push_row(_row("b", id=2, ts=100 * 60.0))  # span of 101 buckets > cap of 5
    with pytest.raises(tf.NoSignalError, match="window too short"):
        fold.finish()  # only 2 RAW buckets, backfill skipped — still no signal


# ---------------------------------------------------------------------------
# CorrelationFold
# ---------------------------------------------------------------------------


def test_correlation_single_agent_raises_no_signal():
    fold = tf.CorrelationFold()
    _push_all(fold, [_row("e", id=1, ts=0.0, level="ERROR"), _row("e2", id=2, ts=1.0, level="ERROR")])
    with pytest.raises(tf.NoSignalError, match="fewer than 2 agents"):
        fold.finish()


def test_correlation_detects_coincident_error_spikes():
    fold = tf.CorrelationFold()
    rows = [
        _row("e1", id=1, ts=0.0, agent="a1", level="ERROR"),
        _row("e2", id=2, ts=1.0, agent="a1", level="ERROR"),   # a1 spikes bucket 0
        _row("e3", id=3, ts=2.0, agent="b2", level="ERROR"),
        _row("e4", id=4, ts=3.0, agent="b2", level="ERROR"),   # b2 spikes bucket 0 too
    ]
    _push_all(fold, rows)
    out = fold.finish()
    assert len(out["correlations"]) == 1
    c = out["correlations"][0]
    assert {c["a"], c["b"]} == {"a1", "b2"} and c["count"] == 1
    assert "no causation" in c["note"]


def test_correlation_detects_reconnect_marker():
    fold = tf.CorrelationFold()
    rows = [
        _row("e1", id=1, ts=0.0, agent="a1", level="ERROR"),
        _row("e2", id=2, ts=1.0, agent="a1", level="ERROR"),   # a1 spikes
        _row("log-agent registered (bus=unix:///x.sock, dir=/y)", id=3, ts=5.0, agent="b2", level="WARNING"),
    ]
    _push_all(fold, rows)
    out = fold.finish()
    assert len(out["correlations"]) == 1  # error_spike x reconnect coincide in bucket 0


def test_correlation_no_coincidence_is_legit_empty_not_error():
    fold = tf.CorrelationFold()
    rows = [
        _row("e1", id=1, ts=0.0, agent="a1", level="ERROR"),
        _row("e2", id=2, ts=1.0, agent="a1", level="ERROR"),   # a1 spikes bucket 0
        _row("e3", id=3, ts=200.0, agent="b2", level="ERROR"),
        _row("e4", id=4, ts=201.0, agent="b2", level="ERROR"), # b2 spikes bucket 3 — no overlap
    ]
    _push_all(fold, rows)
    out = fold.finish()  # runs fine — 2 agents present — just finds nothing
    assert out == {"correlations": [], "omitted_correlations": 0}


def test_correlation_zero_notable_events_raises_no_signal():
    """Copilot P2: 2+ agents present but NOTHING notable ever happened (no
    error spikes, no reconnects) is structurally different from "notable
    events existed but didn't coincide" — the prior version conflated both
    into the same empty list."""
    fold = tf.CorrelationFold()
    rows = [
        _row("quiet a1", id=1, ts=0.0, agent="a1", level="INFO"),
        _row("quiet b2", id=2, ts=1.0, agent="b2", level="INFO"),
        _row("one error a1 (below spike threshold)", id=3, ts=2.0, agent="a1", level="ERROR"),
    ]
    _push_all(fold, rows)
    with pytest.raises(tf.NoSignalError, match="no notable events"):
        fold.finish()


def test_correlation_computes_spikes_independently_of_error_cluster_fold():
    """▸D5/D4 isolation: correlation's error-spike detection must work when
    error_cluster isn't even in the requested transform set."""
    engine = tf.TransformEngine(["correlation"])
    rows = [
        _row("e1", id=1, ts=0.0, agent="a1", level="ERROR"),
        _row("e2", id=2, ts=1.0, agent="a1", level="ERROR"),
        _row("e3", id=3, ts=2.0, agent="b2", level="ERROR"),
        _row("e4", id=4, ts=3.0, agent="b2", level="ERROR"),
    ]
    for r in rows:
        engine.push(r)
    results, errors = engine.finish()
    assert errors == [] and len(results["correlation"]["correlations"]) == 1


# ---------------------------------------------------------------------------
# render_results — shape isolation (the bug flagged during PR-1 review: a
# Phase-2 result must not get a spurious "clusters": [] bolted on)
# ---------------------------------------------------------------------------


def test_render_compact_does_not_pollute_phase2_shapes_with_clusters_key():
    results = {
        "latency_transition": {"transitions": [{"skill": "s", "before_p95_ms": 1.0,
                                                  "after_p95_ms": 2.0, "t": 0.0}],
                                "omitted_transitions": 0},
        "correlation": {"correlations": [{"a": "x", "b": "y", "count": 1, "t": 0.0,
                                           "note": "n"}], "omitted_correlations": 0},
    }
    for detail in ("compact", "brief"):
        rendered = tf.render_results(results, detail)
        assert "clusters" not in rendered["latency_transition"]
        assert "clusters" not in rendered["correlation"]
        assert "first_occurrences" not in rendered["latency_transition"]


def test_render_transitions_and_correlations_pass_through_unchanged():
    results = {
        "latency_transition": {"transitions": [{"skill": "s", "before_p95_ms": 1.0,
                                                  "after_p95_ms": 2.0, "t": 0.0}],
                                "omitted_transitions": 0},
        "correlation": {"correlations": [{"a": "x", "b": "y", "count": 1, "t": 0.0,
                                           "note": "coincidence"}], "omitted_correlations": 0},
    }
    for detail in ("compact", "brief", "full"):
        rendered = tf.render_results(results, detail)
        assert rendered["latency_transition"]["transitions"] == results["latency_transition"]["transitions"]
        assert rendered["correlation"]["correlations"] == results["correlation"]["correlations"]


def test_render_anomalies_compact_drops_raw_sample_keeps_count():
    results = {"anomaly": {"anomalies": [{
        "agent": "a1", "bucket_start_ts": 0.0, "metric": "line_rate", "value": 9,
        "mean": 1.0, "stddev": 1.0, "raw_sample": ["l1", "l2", "l3"],
    }], "omitted_anomalies": 0}}
    rendered = tf.render_results(results, "compact")
    a = rendered["anomaly"]["anomalies"][0]
    assert "raw_sample" not in a and a["raw_sample_omitted"] == 3


def test_render_anomalies_brief_caps_raw_sample_at_five():
    raw = [f"l{i}" for i in range(10)]
    results = {"anomaly": {"anomalies": [{
        "agent": "a1", "bucket_start_ts": 0.0, "metric": "line_rate", "value": 9,
        "mean": 1.0, "stddev": 1.0, "raw_sample": raw,
    }], "omitted_anomalies": 0}}
    rendered = tf.render_results(results, "brief")
    a = rendered["anomaly"]["anomalies"][0]
    assert len(a["raw_sample"]) == 5 and a["raw_sample_truncated"] is True
    # rendering must not mutate the retained results
    assert len(results["anomaly"]["anomalies"][0]["raw_sample"]) == 10


def test_render_anomalies_full_keeps_everything():
    results = {"anomaly": {"anomalies": [{"raw_sample": ["a"] * 30}], "omitted_anomalies": 0}}
    rendered = tf.render_results(results, "full")
    assert len(rendered["anomaly"]["anomalies"][0]["raw_sample"]) == 30


# ---------------------------------------------------------------------------
# Engine: all five transforms together
# ---------------------------------------------------------------------------


def test_engine_all_five_transforms_with_full_signal():
    engine = tf.TransformEngine(list(tf.ALL_TRANSFORMS))
    rows = []
    idc = 0
    # duration lines for latency_transition — early, isolated ts so they
    # don't perturb the anomaly bucket scheme below.
    for i in range(4):
        rows.append(_dur_row(idc, "search", 50.0, float(idc), agent="a1")); idc += 1
    for i in range(4):
        rows.append(_dur_row(idc, "search", 400.0, float(idc), agent="a1")); idc += 1
    # a1's anomaly baseline: 14 quiet minute-buckets (n>=11 needed — see
    # _spiked_rows docstring — for a population-stddev excursion to ever
    # clear k=3 regardless of spike size).
    for b in range(14):
        rows.append(_row(f"quiet{idc}", id=idc, ts=float(6000 + b * 60 + 30), agent="a1")); idc += 1
    # a1's spike bucket — big enough line/error-rate excursion; b2 spikes
    # errors in the SAME 60s bucket for correlation's coincidence detection.
    spike_ts = 99999.0
    for _ in range(60):
        rows.append(_row(f"err{idc}", id=idc, ts=spike_ts, agent="a1", level="ERROR")); idc += 1
    for k in range(3):
        rows.append(_row(f"err{idc}", id=idc, ts=spike_ts + k, agent="b2", level="ERROR")); idc += 1
    for r in rows:
        engine.push(r)
    results, errors = engine.finish()
    assert errors == []
    assert set(results) == set(tf.ALL_TRANSFORMS)
    assert len(results["latency_transition"]["transitions"]) == 1
    assert len(results["correlation"]["correlations"]) == 1
    assert any(a["metric"] == "error_rate" for a in results["anomaly"]["anomalies"])


# ---------------------------------------------------------------------------
# bus_diagnose D10 enrichment: structural guarantee — verdict path untouched
# ---------------------------------------------------------------------------


@pytest.fixture
def client(tmp_path):
    app = create_app(
        db_path=str(tmp_path / "bus.db"),
        config={"agent_log_dir": str(tmp_path / "logs")},
    )
    return TestClient(app)


def test_diagnose_ok_verdict_never_calls_distill(client, monkeypatch):
    import bus.server as srv

    async def _fake_diagnose(self, agent_id, detail="brief"):
        return {"agent_id": agent_id, "verdict": "ok", "recommendation": "no action needed"}

    async def _handle_request_must_not_be_called(self, req):
        raise AssertionError("distill must not be dispatched for an ok verdict")

    monkeypatch.setattr(srv.BusServer, "diagnose", _fake_diagnose)
    monkeypatch.setattr(srv.BusServer, "handle_request", _handle_request_must_not_be_called)
    r = client.get("/v1/diagnose/some-agent")
    assert r.status_code == 200
    assert r.json() == {"agent_id": "some-agent", "verdict": "ok", "recommendation": "no action needed"}


def test_diagnose_crashed_verdict_appends_distill_hint_on_success(client, monkeypatch):
    import bus.server as srv

    async def _fake_diagnose(self, agent_id, detail="brief"):
        return {"agent_id": agent_id, "verdict": "crashed",
                "recommendation": "bus_start_agent('researcher-primary')"}

    async def _fake_handle(self, req):
        return {"result": {
            "traceback_dedup": {"clusters": [{"exc_type": "ValueError", "count": 4}]},
            "anomaly": {"anomalies": [{"agent": "researcher-primary"}]},
        }, "trace_id": "t"}

    monkeypatch.setattr(srv.BusServer, "diagnose", _fake_diagnose)
    monkeypatch.setattr(srv.BusServer, "handle_request", _fake_handle)
    r = client.get("/v1/diagnose/researcher-primary")
    body = r.json()
    assert body["verdict"] == "crashed"                       # untouched
    assert body["recommendation"].startswith("bus_start_agent('researcher-primary')")
    assert "distill:" in body["recommendation"]
    assert "4x ValueError" in body["recommendation"]
    assert "1 rate anomaly" in body["recommendation"]


def test_diagnose_wedged_recommendation_untouched_when_distill_limps(client, monkeypatch):
    import bus.server as srv

    base_rec = "bus_restart_agent('x')"

    async def _fake_diagnose(self, agent_id, detail="brief"):
        return {"agent_id": agent_id, "verdict": "agent_wedged", "recommendation": base_rec}

    async def _fake_handle(self, req):
        return {"error": "no healthy agent found for log-distill"}

    monkeypatch.setattr(srv.BusServer, "diagnose", _fake_diagnose)
    monkeypatch.setattr(srv.BusServer, "handle_request", _fake_handle)
    r = client.get("/v1/diagnose/x")
    body = r.json()
    assert body["verdict"] == "agent_wedged"
    assert body["recommendation"] == base_rec               # byte-identical — no hint appended


def test_diagnose_recommendation_untouched_when_distill_raises(client, monkeypatch):
    import bus.server as srv

    base_rec = "bus_restart_agent('x')"

    async def _fake_diagnose(self, agent_id, detail="brief"):
        return {"agent_id": agent_id, "verdict": "agent_wedged", "recommendation": base_rec}

    async def _raising_handle(self, req):
        raise RuntimeError("boom")

    monkeypatch.setattr(srv.BusServer, "diagnose", _fake_diagnose)
    monkeypatch.setattr(srv.BusServer, "handle_request", _raising_handle)
    r = client.get("/v1/diagnose/x")
    assert r.status_code == 200                              # never a 500
    assert r.json()["recommendation"] == base_rec


def test_diagnose_recommendation_untouched_and_fast_when_distill_hangs(client, monkeypatch):
    import bus.server as srv

    base_rec = "bus_restart_agent('x')"
    monkeypatch.setattr(srv, "DIAGNOSE_ENRICH_TIMEOUT_S", 0.05)

    async def _fake_diagnose(self, agent_id, detail="brief"):
        return {"agent_id": agent_id, "verdict": "agent_wedged", "recommendation": base_rec}

    async def _hanging_handle(self, req):
        await asyncio.sleep(5.0)
        return {"result": {}, "trace_id": "t"}

    monkeypatch.setattr(srv.BusServer, "diagnose", _fake_diagnose)
    monkeypatch.setattr(srv.BusServer, "handle_request", _hanging_handle)
    t0 = time.monotonic()
    r = client.get("/v1/diagnose/x")
    elapsed = time.monotonic() - t0
    assert elapsed < 2.0                                      # bounded by the short timeout
    assert r.json()["recommendation"] == base_rec


def test_diagnose_not_registered_verdict_skips_enrichment(client, monkeypatch):
    import bus.server as srv

    async def _handle_request_must_not_be_called(self, req):
        raise AssertionError("distill must not be dispatched for not_registered")

    monkeypatch.setattr(srv.BusServer, "handle_request", _handle_request_must_not_be_called)
    r = client.get("/v1/diagnose/never-installed")
    assert r.status_code == 200
    assert r.json()["verdict"] == "not_registered"


# ---------------------------------------------------------------------------
# _summarize_diagnose_enrichment — pure function, no route/dispatch needed
# ---------------------------------------------------------------------------


def test_summarize_enrichment_none_on_error_or_non_dict():
    from bus.server import _summarize_diagnose_enrichment as summarize

    assert summarize(None) is None
    assert summarize({"error": "unreachable"}) is None
    assert summarize({}) is None


def test_summarize_enrichment_picks_highest_count_traceback():
    from bus.server import _summarize_diagnose_enrichment as summarize

    hint = summarize({"traceback_dedup": {"clusters": [
        {"exc_type": "KeyError", "count": 2},
        {"exc_type": "ValueError", "count": 9},
    ]}})
    assert hint == "9x ValueError traceback in last 15m"


def test_summarize_enrichment_combines_traceback_and_anomaly():
    from bus.server import _summarize_diagnose_enrichment as summarize

    hint = summarize({
        "traceback_dedup": {"clusters": [{"exc_type": "OSError", "count": 1}]},
        "anomaly": {"anomalies": [{}, {}]},
    })
    assert hint == "1x OSError traceback in last 15m; 2 rate anomaly window(s)"


def test_summarize_enrichment_never_raises_on_malformed_payload():
    """Copilot: max()'s key lambda could blow up on a non-dict cluster or a
    non-numeric count — the docstring promises 'never raises'; prove it."""
    from bus.server import _summarize_diagnose_enrichment as summarize

    assert summarize({"traceback_dedup": {"clusters": "not-a-list"}}) is None
    assert summarize({"traceback_dedup": {"clusters": ["not-a-dict"]}}) is None
    assert summarize({"traceback_dedup": {"clusters": [{"exc_type": "X", "count": None}]}}) is None
    assert summarize({"traceback_dedup": {"clusters": [{"exc_type": "X", "count": "nine"}]}}) is None
    assert summarize({"anomaly": {"anomalies": "not-a-list"}}) is None
    # A malformed traceback part must not sink a valid anomaly part.
    hint = summarize({
        "traceback_dedup": {"clusters": [{"count": "bad"}]},
        "anomaly": {"anomalies": [{}]},
    })
    assert hint == "1 rate anomaly window(s)"
    # One valid ranked cluster among malformed ones still wins.
    hint = summarize({"traceback_dedup": {"clusters": [
        "garbage", {"exc_type": "Y", "count": 3},
    ]}})
    assert hint == "3x Y traceback in last 15m"


def test_summarize_enrichment_rejects_missing_or_empty_exc_type():
    """Copilot round 4: a count-valid cluster missing exc_type must not
    render as the confusing "3x None traceback…" — same discipline as the
    count filter, now applied to exc_type too."""
    from bus.server import _summarize_diagnose_enrichment as summarize

    assert summarize({"traceback_dedup": {"clusters": [{"count": 3}]}}) is None
    assert summarize({"traceback_dedup": {"clusters": [{"count": 3, "exc_type": None}]}}) is None
    assert summarize({"traceback_dedup": {"clusters": [{"count": 3, "exc_type": ""}]}}) is None
    # A missing-exc_type cluster is skipped; a valid one alongside it still wins.
    hint = summarize({"traceback_dedup": {"clusters": [
        {"count": 9, "exc_type": None}, {"count": 3, "exc_type": "ValueError"},
    ]}})
    assert hint == "3x ValueError traceback in last 15m"
