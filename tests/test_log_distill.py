"""L2 distill Phase 1 (fr_khonliang-bus_331fadc8, docs/log-agent-design.md).

Covers: the substrate's read-only mode + chunked newest-slice scan() + the
writer-side ts index (▸D1/▸D3/▸D4), the pure Phase-1 transforms (traceback
reassembly with headline absorption ▸D2, hashing, error clustering with
masks, explicit caps), per-transform isolation (D4), the distill agent's
protocol dispatch + read-only self_test (▸D6), and the /v1/logs/distill
route's limp verdict through the shared dispatch helper (D5).
"""

from __future__ import annotations

import os
import sqlite3
import time

import pytest
from fastapi.testclient import TestClient

from bus.log_agent.substrate import LogRecord, SqliteSubstrate
from bus.log_distill import transforms as tf
from bus.log_distill.agent import LogDistillAgent
from bus.server import create_app


def _rec(msg: str, agent: str = "a1", ts: float | None = None, level: str | None = "INFO"):
    return LogRecord(ts=ts if ts is not None else time.time(), agent_id=agent, level=level, message=msg)


def _row(msg: str, *, id: int, agent: str = "a1", ts: float = 1000.0, level: str | None = None):
    return {"id": id, "ts": ts, "agent_id": agent, "level": level, "message": msg}


_TB_LINES = [
    "Traceback (most recent call last):",
    '  File "/opt/app/worker.py", line 42, in run',
    "    step()",
    '  File "/opt/app/steps.py", line 7, in step',
    "    raise ValueError(f\"boom {n}\")",
    "ValueError: boom 41",
]


def _rows(lines: list[str], *, start_id: int = 1, agent: str = "a1", ts: float = 1000.0,
          level: str | None = None) -> list[dict]:
    return [_row(m, id=start_id + i, agent=agent, ts=ts, level=level) for i, m in enumerate(lines)]


# ---------------------------------------------------------------------------
# Substrate: writer index, read-only mode, scan(), count()
# ---------------------------------------------------------------------------


def test_writer_creates_ts_index_including_on_existing_db(tmp_path):
    """▸D4: idx_log_lines_ts is writer-owned DDL and must appear on a fresh
    db AND retrofit onto a pre-index db (IF NOT EXISTS on every init)."""
    db = tmp_path / "sub.db"
    SqliteSubstrate(db)
    con = sqlite3.connect(db)
    con.execute("DROP INDEX idx_log_lines_ts")
    con.commit()
    con.close()
    SqliteSubstrate(db)  # re-open: the L1 upgrade path
    con = sqlite3.connect(db)
    names = {r[0] for r in con.execute(
        "SELECT name FROM sqlite_master WHERE type='index'"
    )}
    con.close()
    assert "idx_log_lines_ts" in names


def test_read_only_reads_but_cannot_write(tmp_path):
    writer = SqliteSubstrate(tmp_path / "sub.db")
    writer.ingest([_rec("hello")])
    ro = SqliteSubstrate(tmp_path / "sub.db", read_only=True)
    assert ro.count(since=0.0) == 1
    assert [r["message"] for r in ro.query()] == ["hello"]
    # mode=ro is structural: sqlite itself refuses the write.
    with pytest.raises(sqlite3.OperationalError):
        ro.ingest([_rec("nope")])


def test_read_only_missing_db_is_unreachable_not_created(tmp_path):
    """A reader must leave zero marks: no db file created, per-call failure
    reported as unreachable (honest best-effort degradation)."""
    path = tmp_path / "absent" / "sub.db"
    ro = SqliteSubstrate(path, read_only=True)
    assert ro.status()["reachable"] is False
    assert not path.exists() and not path.parent.exists()


def test_scan_ascending_id_with_id_exposed(tmp_path):
    s = SqliteSubstrate(tmp_path / "sub.db")
    s.ingest([_rec(f"m{i}", ts=100.0 + i) for i in range(5)])
    rows = list(s.scan(since=0.0))
    assert [r["message"] for r in rows] == [f"m{i}" for i in range(5)]
    ids = [r["id"] for r in rows]
    assert ids == sorted(ids)


def test_scan_window_filters_apply_on_ts(tmp_path):
    s = SqliteSubstrate(tmp_path / "sub.db")
    s.ingest([
        _rec("old", ts=10.0), _rec("in", ts=20.0),
        _rec("other-agent", agent="a2", ts=21.0), _rec("late", ts=30.0),
    ])
    assert [r["message"] for r in s.scan(since=15.0, until=25.0)] == ["in", "other-agent"]
    assert [r["message"] for r in s.scan(since=15.0, until=25.0, agent_id="a1")] == ["in"]
    assert s.count(since=15.0, until=25.0) == 2
    assert s.count(since=15.0, until=25.0, agent_id="a1") == 1


def test_scan_over_cap_keeps_newest_slice(tmp_path):
    """▸D1: an over-cap window yields the NEWEST max_rows rows — a naive
    ascending cap would keep the oldest slice and drop the incident data."""
    s = SqliteSubstrate(tmp_path / "sub.db")
    s.ingest([_rec(f"m{i:03d}", ts=100.0 + i) for i in range(10)])
    rows = list(s.scan(since=0.0, max_rows=4))
    assert [r["message"] for r in rows] == ["m006", "m007", "m008", "m009"]


def test_scan_freezes_upper_bound_against_concurrent_ingest(tmp_path):
    """Rows appended AFTER the scan seeded must not be chased (codex P2):
    with an open-ended until, `id > last_id` alone would keep matching the
    writer's tail and blow past max_rows under sustained ingest."""
    s = SqliteSubstrate(tmp_path / "sub.db")
    s.ingest([_rec(f"m{i:03d}", ts=100.0 + i) for i in range(6)])
    it = s.scan(since=0.0, batch=2)
    got = [next(it)["message"], next(it)["message"]]    # first batch consumed
    s.ingest([_rec("appended-mid-scan", ts=200.0)])     # writer keeps writing
    got += [r["message"] for r in it]
    assert got == [f"m{i:03d}" for i in range(6)]       # frozen snapshot bound
    assert "appended-mid-scan" not in got


def test_scan_nonpositive_max_rows_yields_nothing(tmp_path):
    s = SqliteSubstrate(tmp_path / "sub.db")
    s.ingest([_rec("x")])
    assert list(s.scan(since=0.0, max_rows=0)) == []    # not newest-1 (codex)
    assert list(s.scan(since=0.0, max_rows=-5)) == []


def test_scan_chunked_batches_complete_and_ordered(tmp_path):
    """▸D3: keyset pagination across many short read transactions must return
    exactly the window, in id order, with no seam duplicates/losses."""
    s = SqliteSubstrate(tmp_path / "sub.db")
    s.ingest([_rec(f"m{i:03d}", ts=100.0 + i) for i in range(23)])
    rows = list(s.scan(since=0.0, batch=5))
    assert [r["message"] for r in rows] == [f"m{i:03d}" for i in range(23)]


# ---------------------------------------------------------------------------
# Transforms: traceback reassembly + hashing (D8)
# ---------------------------------------------------------------------------


def test_reassembly_basic_traceback():
    r = tf.TracebackReassembler()
    events, leftovers = [], []
    for row in _rows(_TB_LINES):
        ev, lo = r.push(row)
        events += ev
        leftovers += lo
    leftovers += r.flush()
    assert len(events) == 1 and leftovers == []
    ev = events[0]
    assert ev.exc_type == "ValueError"
    assert ev.frames == [("worker.py", "run"), ("steps.py", "step")]
    assert ev.full_text() == "\n".join(_TB_LINES)


def test_reassembly_absorbs_headline_and_excludes_it_from_clustering():
    """▸D2: a logger.exception() headline rides the traceback event and must
    NOT double-count as an error cluster."""
    headline = _row("2026-07-01 10:00:00,000 worker ERROR job failed",
                    id=1, level="ERROR", ts=500.0)
    r = tf.TracebackReassembler()
    events, leftovers = [], []
    for row in [headline, *_rows(_TB_LINES, start_id=2)]:
        ev, lo = r.push(row)
        events += ev
        leftovers += lo
    leftovers += r.flush()
    assert leftovers == []                      # headline absorbed, not leftover
    ev = events[0]
    assert ev.headline == headline["message"]
    assert ev.ts == 500.0                       # the PARSED headline ts wins
    assert ev.full_text().startswith(headline["message"])


def test_reassembly_headline_without_traceback_stays_a_row():
    r = tf.TracebackReassembler()
    e1, l1 = r.push(_row("plain error", id=1, level="ERROR"))
    e2, l2 = r.push(_row("normal info", id=2, level="INFO"))
    assert e1 == l1 == []                       # held back one step
    assert [x["message"] for x in l2] == ["plain error", "normal info"]


def test_reassembly_interleaved_agents_and_split_ids():
    """Per-agent sequences: another agent's rows landing between one agent's
    sweep batches (id gaps) must not break that agent's traceback."""
    a_rows = _rows(_TB_LINES[:3], start_id=1, agent="a1")
    b_rows = _rows(["b noise"], start_id=4, agent="b2")
    a_rest = _rows(_TB_LINES[3:], start_id=5, agent="a1")
    r = tf.TracebackReassembler()
    events, leftovers = [], []
    for row in a_rows + b_rows + a_rest:
        ev, lo = r.push(row)
        events += ev
        leftovers += lo
    leftovers += r.flush()
    assert len(events) == 1 and events[0].agent_id == "a1"
    assert [x["message"] for x in leftovers] == ["b noise"]


def test_reassembly_sliced_traceback_degrades_to_leftovers():
    """A window boundary that slices a traceback leaves orphan rows — they
    fall through to line clustering (degradation, not loss)."""
    r = tf.TracebackReassembler()
    leftovers = []
    for row in _rows(_TB_LINES[:4]):            # no closing exc line
        _, lo = r.push(row)
        leftovers += lo
    leftovers += r.flush()
    assert [x["message"] for x in leftovers] == _TB_LINES[:4]


def test_reassembly_sliced_traceback_gives_back_absorbed_headline():
    """codex P2: a headline absorbed into a traceback that then gets sliced
    (window boundary / row cap) must return to the leftovers — otherwise the
    incident's actual ERROR row silently vanishes from error clustering."""
    headline = _row("2026-07-01 10:00:00,000 w ERROR job failed",
                    id=1, level="ERROR", ts=500.0)
    r = tf.TracebackReassembler()
    leftovers = []
    for row in [headline, *_rows(_TB_LINES[:4], start_id=2)]:  # no closer
        _, lo = r.push(row)
        leftovers += lo
    leftovers += r.flush()
    assert [x["message"] for x in leftovers] == [headline["message"], *_TB_LINES[:4]]

    # Same rule on the mid-stream abort path (a parsed row interleaves).
    r = tf.TracebackReassembler()
    leftovers = []
    for row in [headline, *_rows(_TB_LINES[:3], start_id=2),
                _row("2026-07-01 10:00:09,000 w INFO next tick", id=9, level="INFO")]:
        _, lo = r.push(row)
        leftovers += lo
    assert leftovers[0]["message"] == headline["message"]


def test_traceback_hash_ignores_lines_and_messages_keeps_frames_and_type():
    def ev(lines):
        r = tf.TracebackReassembler()
        out = []
        for row in _rows(lines):
            out += r.push(row)[0]
        return out[0]

    base = ev(_TB_LINES)
    same_shape = ev([
        "Traceback (most recent call last):",
        '  File "/NEW/PATH/worker.py", line 999, in run',   # moved + renumbered
        "    step()",
        '  File "/opt/app/steps.py", line 8, in step',
        "    raise ValueError(f\"boom {n}\")",
        "ValueError: boom 42",                              # different message
    ])
    other_type = ev(_TB_LINES[:-1] + ["KeyError: boom 41"])
    assert base.traceback_hash == same_shape.traceback_hash   # survives deploys
    assert base.traceback_hash != other_type.traceback_hash


# ---------------------------------------------------------------------------
# Transforms: error clustering + masks + caps (D7/D8)
# ---------------------------------------------------------------------------


def test_template_key_masks():
    assert tf.template_key("job 123 took 45ms") == "job <n> took <n>ms"
    assert tf.template_key("req 550e8400-e29b-41d4-a716-446655440000 failed") == "req <uuid> failed"
    assert tf.template_key("trace deadbeefcafe1234") == "trace <hex>"
    assert tf.template_key("code 12345678 seen") == "code <n> seen"  # all digits = number, not hex
    # The fleet-standard prefix (asctime + logger NAME + level) is stripped so
    # the key is cross-agent — per-agent logger names must not split clusters.
    a = tf.template_key("2026-07-01 10:00:00,123 researcher ERROR timeout after 30s")
    b = tf.template_key("2026-07-01 11:22:33,456 reviewer ERROR timeout after 60s")
    assert a == b == "timeout after <n>s"


def test_error_cluster_fold_groups_cross_agent():
    fold = tf.ErrorClusterFold()
    fold.push_row(_row("x ERROR timeout after 30s", id=1, ts=10.0, level="ERROR", agent="a1"))
    fold.push_row(_row("x ERROR timeout after 60s", id=2, ts=20.0, level="ERROR", agent="b2"))
    fold.push_row(_row("some info", id=3, level="INFO"))        # not clustered
    fold.push_row(_row("unparsed", id=4, level=None))           # not clustered
    out = fold.finish()
    assert len(out["clusters"]) == 1
    c = out["clusters"][0]
    assert c["count"] == 2 and c["agent_ids"] == ["a1", "b2"]
    assert c["first_seen"] == 10.0 and c["last_seen"] == 20.0
    assert c["sample"] == "x ERROR timeout after 30s"           # first, verbatim


def test_cluster_caps_are_marked_and_singletons_survive():
    """The 10×-outlier rule: count-1 clusters are features, always included
    (up to K, newest first) — and every omission is marked, never silent."""
    fold = tf.ErrorClusterFold(top_k=2)
    i = 0
    for n_dup, tag in ((5, "hot"), (3, "warm"), (2, "cool")):
        for _ in range(n_dup):
            i += 1
            fold.push_row(_row(f"{tag} failure", id=i, ts=float(i), level="ERROR"))
    for s in range(3):
        i += 1
        fold.push_row(_row(f"one-off {chr(97 + s)} event", id=i, ts=float(i), level="ERROR"))
    out = fold.finish()
    multis = [c for c in out["clusters"] if c["count"] > 1]
    singles = [c for c in out["clusters"] if c["count"] == 1]
    assert [c["count"] for c in multis] == [5, 3]               # top-K by count
    assert len(singles) == 2                                    # up to K, newest first
    assert singles[0]["last_seen"] > singles[1]["last_seen"]
    assert out["omitted_clusters"] == 1 and out["omitted_singletons"] == 1


def test_traceback_dedup_fold_counts_and_keeps_first_verbatim():
    fold = tf.TracebackDedupFold()
    for start, msg_n in ((1, 41), (10, 77)):
        r = tf.TracebackReassembler()
        lines = _TB_LINES[:-1] + [f"ValueError: boom {msg_n}"]
        for row in _rows(lines, start_id=start):
            for ev in r.push(row)[0]:
                fold.push_event(ev)
    out = fold.finish()
    assert len(out["clusters"]) == 1
    assert out["clusters"][0]["count"] == 2
    assert out["clusters"][0]["exc_type"] == "ValueError"
    # First occurrence preserved VERBATIM — message and all.
    assert out["first_occurrences"][0]["text"] == "\n".join(_TB_LINES)


# ---------------------------------------------------------------------------
# Engine: shared pass, isolation, rendering (D3/D4/D7)
# ---------------------------------------------------------------------------


def _mixed_rows() -> list[dict]:
    rows = [_row("2026-07-01 10:00:00,000 w ERROR job 12 failed", id=1, ts=100.0, level="ERROR")]
    rows += _rows(_TB_LINES, start_id=2, ts=101.0)
    rows.append(_row("2026-07-01 10:00:02,000 w ERROR job 13 failed", id=8, ts=102.0, level="ERROR"))
    return rows


def test_engine_shared_pass_both_transforms():
    engine = tf.TransformEngine(list(tf.PHASE1_TRANSFORMS))
    for row in _mixed_rows():
        engine.push(row)
    results, errors = engine.finish()
    assert errors == []
    # Headline (id=1) absorbed into the traceback → ONE error cluster (id=8's
    # template matches id=1's, but id=1 must not double-count).
    assert len(results["error_cluster"]["clusters"]) == 1
    assert results["error_cluster"]["clusters"][0]["count"] == 1
    assert len(results["traceback_dedup"]["clusters"]) == 1
    assert results["traceback_dedup"]["clusters"][0]["headline"].endswith("job 12 failed")


def test_engine_per_transform_isolation(monkeypatch):
    """D4 (FR acceptance verbatim): one transform failing → errors[] entry +
    partial, the others still return populated."""
    monkeypatch.setattr(
        tf.ErrorClusterFold, "push_row",
        lambda self, row: (_ for _ in ()).throw(RuntimeError("fold exploded")),
    )
    engine = tf.TransformEngine(list(tf.PHASE1_TRANSFORMS))
    for row in _mixed_rows():
        engine.push(row)
    results, errors = engine.finish()
    assert [e["transform"] for e in errors] == ["error_cluster"]
    assert "fold exploded" in errors[0]["error"]
    assert len(results["traceback_dedup"]["clusters"]) == 1    # survivor populated


def test_engine_unknown_transform_reports_not_pretend():
    # Phase 2 is implemented now (L2 PR 2) — an empty engine (no rows pushed)
    # still honestly no-signals per-transform rather than pretending success.
    engine = tf.TransformEngine(["anomaly", "nonsense", "traceback_dedup"])
    results, errors = engine.finish()
    by_name = {e["transform"]: e["error"] for e in errors}
    assert by_name["anomaly"] == "no rows in window for anomaly detection"
    assert by_name["nonsense"] == "unknown transform"
    assert "traceback_dedup" in results


def test_render_detail_gates_rendering_not_retention():
    engine = tf.TransformEngine(list(tf.PHASE1_TRANSFORMS))
    for row in _mixed_rows():
        engine.push(row)
    results, _ = engine.finish()

    compact = tf.render_results(results, "compact")
    assert "sample" not in compact["error_cluster"]["clusters"][0]
    # The cluster KEY survives compact — template is to an error cluster what
    # traceback_hash is to a traceback cluster (Copilot).
    assert compact["error_cluster"]["clusters"][0]["template"]
    assert compact["traceback_dedup"]["first_occurrences"] == []
    assert compact["traceback_dedup"]["first_occurrences_omitted"] == 1

    full = tf.render_results(results, "full")
    # Verbatim first occurrence, absorbed headline included (▸D2).
    assert full["traceback_dedup"]["first_occurrences"][0]["text"] == "\n".join(
        ["2026-07-01 10:00:00,000 w ERROR job 12 failed", *_TB_LINES]
    )

    long_results = {"error_cluster": {"clusters": [{
        "template": "t", "count": 1, "last_seen": 1.0, "first_seen": 1.0,
        "sample": "x" * 1000,
    }], "omitted_clusters": 0, "omitted_singletons": 0}}
    brief = tf.render_results(long_results, "brief")
    c = brief["error_cluster"]["clusters"][0]
    assert len(c["sample"]) == tf.BRIEF_SAMPLE_CHARS and c["sample_truncated"] is True
    # brief rendering must not mutate the retained results
    assert len(long_results["error_cluster"]["clusters"][0]["sample"]) == 1000


# ---------------------------------------------------------------------------
# Distill agent: protocol + skills (D1/D6)
# ---------------------------------------------------------------------------


def _seeded(tmp_path) -> tuple[SqliteSubstrate, LogDistillAgent]:
    writer = SqliteSubstrate(tmp_path / "logs" / "substrate.db")
    now = time.time()
    writer.ingest(
        [_rec("2026-07-01 10:00:00,000 w ERROR job 12 failed", ts=now - 60, level="ERROR")]
        + [_rec(m, ts=now - 59, level=None) for m in _TB_LINES]
        + [_rec("2026-07-01 10:00:02,000 w ERROR job 13 failed", ts=now - 58, level="ERROR")]
    )
    agent = LogDistillAgent("log-distill", "http://localhost:9", str(tmp_path / "logs"))
    return writer, agent


def test_register_payload_shape(tmp_path):
    (tmp_path / "logs").mkdir()
    p = LogDistillAgent("log-distill", "http://localhost:9", str(tmp_path / "logs")).register_payload()
    assert p["agent_type"] == "log-distill"     # explicit — id-derived would be "log"
    assert p["pid"] == os.getpid()
    assert {s["name"] for s in p["skills"]} == {
        "logs_distill", "substrate_status", "self_test", "health_check",
    }
    assert p["welcome"]["agent_type"] == "log-distill"


def test_logs_distill_summary_shape(tmp_path):
    _, agent = _seeded(tmp_path)
    reply = agent.handle_message({
        "type": "request", "operation": "logs_distill",
        "args": {"since": 0.0, "transforms": ["error_cluster", "traceback_dedup"]},
        "correlation_id": "c-1",
    })
    assert reply["type"] == "response" and reply["correlation_id"] == "c-1"
    s = reply["result"]
    assert s["raw_line_count"] == 8 and s["scanned_rows"] == 8
    assert s["truncated"] is False and s["partial"] is False and s["errors"] == []
    assert s["transforms_run"] == ["error_cluster", "traceback_dedup"]
    assert len(s["error_cluster"]["clusters"]) == 1             # headline absorbed
    assert len(s["traceback_dedup"]["clusters"]) == 1
    # 8 raw lines → 3 output units (1 error cluster + 1 tb cluster + 1 first).
    assert s["reduction_ratio"] == pytest.approx(8 / 3)


def test_logs_distill_default_transforms_run_all_five(tmp_path):
    """The default (no ``transforms`` arg) now runs ALL FIVE — Phase 2 is
    implemented — and Phase-2 folds honestly no-signal on this small
    single-agent window rather than silently omitting themselves."""
    _, agent = _seeded(tmp_path)
    s = agent.skill_logs_distill({"since": 0.0})
    assert s["transforms_run"] == ["error_cluster", "traceback_dedup"]
    assert s["partial"] is True
    by_name = {e["transform"]: e["error"] for e in s["errors"]}
    assert by_name["latency_transition"] == "no duration signal in window"
    assert by_name["correlation"] == "fewer than 2 agents in window — no cross-agent signal"
    assert "anomaly detection" in by_name["anomaly"]
    # Phase-1 output is untouched by Phase-2's no-signal (per-transform isolation).
    assert len(s["error_cluster"]["clusters"]) == 1


def test_logs_distill_respects_transform_selection_and_detail(tmp_path):
    _, agent = _seeded(tmp_path)
    s = agent.skill_logs_distill({"since": 0.0, "transforms": ["error_cluster"], "detail": "compact"})
    assert s["transforms_run"] == ["error_cluster"]
    assert "traceback_dedup" not in s
    assert "sample" not in s["error_cluster"]["clusters"][0]    # compact rendering


def test_logs_distill_truncation_is_explicit(tmp_path, monkeypatch):
    import bus.log_distill.agent as da

    monkeypatch.setattr(da, "MAX_SCAN_ROWS", 4)
    writer = SqliteSubstrate(tmp_path / "logs" / "substrate.db")
    writer.ingest([_rec(f"e {i}", ts=100.0 + i, level="ERROR") for i in range(10)])
    agent = LogDistillAgent("log-distill", "http://x", str(tmp_path / "logs"))
    s = agent.skill_logs_distill({"since": 0.0})
    assert s["truncated"] is True and s["scanned_rows"] == 4
    assert s["raw_line_count"] == 10
    assert s["effective_since"] == 106.0        # newest slice, not oldest (▸D1)


def test_logs_distill_unreachable_substrate_errors_for_limp_path(tmp_path):
    agent = LogDistillAgent("log-distill", "http://x", str(tmp_path / "nowhere"))
    reply = agent.handle_message({
        "type": "request", "operation": "logs_distill",
        "args": {"since": 0.0}, "correlation_id": "c",
    })
    # An error reply — the bus route maps it onto the limp verdict (D5);
    # never a plausible-but-empty 200 summary.
    assert reply["type"] == "error" and reply["retryable"] is True


def test_substrate_status_read_side(tmp_path):
    _, agent = _seeded(tmp_path)
    st = agent.skill_substrate_status({})
    assert st["reachable"] is True and st["read_only"] is True
    assert st["line_count"] == 8
    assert "retention_window_s" not in st       # writer-side concerns are L1's
    assert "drop_count_24h" not in st


def test_self_test_is_read_only_and_reports_staleness(tmp_path):
    writer, agent = _seeded(tmp_path)
    before = writer.count(since=0.0)
    result = agent.skill_self_test({})
    assert result["ok"] is True and result["structure_ok"] is True
    assert result["stale"] is False             # just ingested
    assert writer.count(since=0.0) == before    # wrote NOTHING (▸D6)
    assert result["read_only"] is True


def test_handle_message_unknown_op_and_type(tmp_path):
    (tmp_path / "logs").mkdir()
    a = LogDistillAgent("log-distill", "http://x", str(tmp_path / "logs"))
    err = a.handle_message({"type": "request", "operation": "nope", "correlation_id": "c"})
    assert err["type"] == "error" and err["retryable"] is False
    assert a.handle_message({"type": "pong"}) is None


def test_main_fails_closed_when_log_dir_disabled(monkeypatch):
    import bus.log_distill.__main__ as dm
    monkeypatch.setattr("sys.argv", ["log-distill", "--log-dir", ""])
    with pytest.raises(SystemExit, match="disabled"):
        dm.main()


# ---------------------------------------------------------------------------
# Route: /v1/logs/distill limp verdict via the shared helper (D5)
# ---------------------------------------------------------------------------


@pytest.fixture
def client(tmp_path):
    app = create_app(
        db_path=str(tmp_path / "bus.db"),
        config={"agent_log_dir": str(tmp_path / "logs")},
    )
    return TestClient(app)


def test_distill_limp_verdict_when_no_agent(client):
    r = client.get("/v1/logs/distill", params={"since": 0.0})
    assert r.status_code == 503
    detail = r.json()["detail"]
    assert detail["error"] == "distill agent unreachable"
    # ONE layer down — the raw query, not the files (bus_logs_query's own
    # verdict names L0 if L1 is also down).
    assert "bus_logs_query" in detail["hint"]


def test_distill_route_dispatch_and_unwrap(client, monkeypatch):
    import bus.server as srv

    captured: dict = {}

    async def _fake_handle(self, req):
        captured["operation"] = req.operation
        captured["args"] = req.args
        return {"result": {"raw_line_count": 0, "partial": False}, "trace_id": "t-1"}

    monkeypatch.setattr(srv.BusServer, "handle_request", _fake_handle)
    r = client.get("/v1/logs/distill", params={
        "since": 5.0, "transforms": "error_cluster, traceback_dedup", "detail": "full",
    })
    assert r.status_code == 200
    assert r.json() == {"raw_line_count": 0, "partial": False, "trace_id": "t-1"}
    assert captured["operation"] == "logs_distill"
    assert captured["args"]["transforms"] == ["error_cluster", "traceback_dedup"]
    assert captured["args"]["detail"] == "full"


def test_distill_route_skips_squatter_and_falls_back_to_type(client, tmp_path, monkeypatch):
    """The shared helper carries the hard-won logs/query rules (D5): a
    squatter on the canonical id is skipped; type routing serves."""
    import bus.server as srv
    from bus.db import BusDB

    db = BusDB(str(tmp_path / "bus.db"))
    db.register_agent("log-distill", "researcher", callback_url="", pid=999999)
    # Precondition pin: the squatter row IS in the db the client's app uses —
    # without this, calls == ["type"] would also pass with no row at all
    # (Copilot), proving nothing about the skip logic.
    assert db.get_registration("log-distill")["agent_type"] == "researcher"
    calls: list[str] = []

    async def _fake_handle(self, req):
        calls.append("canonical" if req.agent_id == "log-distill" else "type")
        return {"result": {"raw_line_count": 0}, "trace_id": "t"}

    monkeypatch.setattr(srv.BusServer, "handle_request", _fake_handle)
    r = client.get("/v1/logs/distill", params={"since": 0.0})
    assert r.status_code == 200
    assert calls == ["type"]


def test_distill_route_survives_raising_dispatch(client, tmp_path, monkeypatch):
    import bus.server as srv
    from bus.db import BusDB

    BusDB(str(tmp_path / "bus.db")).register_agent(
        "log-distill", "log-distill", callback_url="ws://connected", pid=999999
    )
    calls: list[str] = []

    async def _always_raises(self, req):
        calls.append("canonical" if req.agent_id == "log-distill" else "type")
        raise RuntimeError("Unsupported protocol 'ws'")

    monkeypatch.setattr(srv.BusServer, "handle_request", _always_raises)
    r = client.get("/v1/logs/distill", params={"since": 0.0})
    assert r.status_code == 503                 # limp verdict, never a 500
    assert "dispatch failed" in r.json()["detail"]["cause"]
    # The registration WAS consulted: canonical-id dispatch raised first,
    # then the type-routing fallback raised too (pins that the row landed
    # in the db the app reads — Copilot).
    assert calls == ["canonical", "type"]


def test_logs_query_route_still_limps_after_refactor(client, tmp_path):
    """The D5 factoring must not change /v1/logs/query behavior (its own
    suite covers the rest; this pins the shared-helper wiring)."""
    r = client.get("/v1/logs/query", params={"pattern": "x"})
    assert r.status_code == 503
    assert r.json()["detail"]["error"] == "log agent unreachable"
    assert str(tmp_path / "logs") in r.json()["detail"]["hint"]
