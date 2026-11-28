from __future__ import annotations

import base64
import hashlib
import json
import subprocess
import sys
from pathlib import Path

import pytest

from bus import artifact_export
from bus.artifacts import ArtifactStore


def _args(db, out: Path, *options: str) -> list[str]:
    return ["--db", db.db_path, "--out", str(out), *options]


def _read_batches(out: Path) -> tuple[dict, list[dict]]:
    manifest = json.loads((out / "manifest.json").read_bytes())
    rows = []
    for batch in manifest["batches"]:
        data = (out / batch["file"]).read_bytes()
        assert hashlib.sha256(data).hexdigest() == batch["sha256"]
        page = [json.loads(line) for line in data.splitlines()]
        assert len(page) == batch["count"]
        assert sum(row["size"] for row in page) == batch["total_bytes"]
        assert page[0]["id"] == batch["first_id"]
        assert page[-1]["id"] == batch["last_id"]
        rows.extend(page)
    assert len(rows) == manifest["count"]
    assert sum(row["size"] for row in rows) == manifest["total_bytes"]
    assert (rows[-1]["id"] if rows else None) == manifest["high_water_id"]
    return manifest, rows


def test_byte_complete_cli_export_and_resume(db, tmp_path):
    store = ArtifactStore(db)
    content = "雪😀e\u0301\r\n" * 4_000 + "\0trailing\r\n"
    ttl = "2030-12-01T00:00:00.000000Z"
    for i in reversed(range(103)):
        store.create(
            artifact_id=f"art_{i:03}", kind="test_output", title="Résumé", producer="developer",
            session_id="session-一", trace_id="trace-A", content_type="text/x-log",
            content=content if i == 101 else str(i), ttl=ttl,
            metadata={"label": "héllo", "nested": [True, None]}, source_artifacts=["art_source"],
        )
    with db.conn() as conn:
        conn.execute("ALTER TABLE artifacts ADD COLUMN legacy_data BLOB")
        conn.execute("UPDATE artifacts SET legacy_data = ? WHERE id = 'art_101'", (b"\0\xff",))

    first = tmp_path / "first"
    subprocess.run(
        [sys.executable, "-m", "bus.artifact_export", *_args(db, first, "--limit", "101")],
        check=True, capture_output=True, text=True,
    )
    first_manifest, first_rows = _read_batches(first)
    assert [batch["count"] for batch in first_manifest["batches"]] == [100, 1]
    assert first_manifest["high_water_id"] == "art_100"
    assert first_manifest["has_more"] is True
    resumed = tmp_path / "resumed"
    resumed.mkdir()
    artifact_export.main(_args(db, resumed, "--after-id", first_manifest["high_water_id"]))
    resumed_manifest, resumed_rows = _read_batches(resumed)
    assert resumed_manifest["has_more"] is False
    assert resumed_manifest["watermark"] == first_manifest["watermark"]
    assert [row["id"] for row in first_rows + resumed_rows] == [f"art_{i:03}" for i in range(103)]
    raw = content.encode("utf-8")
    actual = resumed_rows[0].copy()
    assert base64.b64decode(actual.pop("content_b64"), validate=True) == raw
    assert actual == {
        "id": "art_101", "kind": "test_output", "title": "Résumé", "producer": "developer",
        "session_id": "session-一", "trace_id": "trace-A", "content_type": "text/x-log",
        "sha256": hashlib.sha256(raw).hexdigest(), "size": len(raw),
        "metadata": {"label": "héllo", "nested": [True, None]}, "source_artifacts": ["art_source"],
        "ttl": ttl, "created_at": store.metadata("art_101")["created_at"],
        "extra": {"legacy_data": {"$sqlite_blob_b64": "AP8="}},
    }


def test_snapshot_excludes_concurrent_appends_and_delta_recovers_them(db, tmp_path, monkeypatch):
    store = ArtifactStore(db)
    for i in range(102):
        store.create(artifact_id=f"art_{i:03}", kind="test", title="test", content="original")
    import_row = artifact_export._import_row

    def append_on_first_row(source):
        monkeypatch.setattr(artifact_export, "_import_row", import_row)
        store.create(artifact_id="art_000a", kind="test", title="test", content="lower ID")
        store.create(artifact_id="art_999", kind="test", title="test", content="higher ID")
        return import_row(source)

    monkeypatch.setattr(artifact_export, "_import_row", append_on_first_row)
    baseline = tmp_path / "baseline"
    artifact_export.main(_args(db, baseline))
    baseline_manifest, baseline_rows = _read_batches(baseline)
    assert [row["id"] for row in baseline_rows] == [f"art_{i:03}" for i in range(102)]

    delta = tmp_path / "delta"
    artifact_export.main(_args(db, delta, "--since-watermark", baseline_manifest["watermark"]))
    delta_manifest, delta_rows = _read_batches(delta)
    assert [row["id"] for row in delta_rows] == ["art_000a", "art_999"]
    empty_delta = tmp_path / "empty_delta"
    artifact_export.main(_args(db, empty_delta, "--since-watermark", delta_manifest["watermark"]))
    assert _read_batches(empty_delta)[1] == []


@pytest.mark.parametrize("mutation", [
    "UPDATE artifacts SET metadata = '{}' WHERE id = 'art_original'",
    "DELETE FROM artifacts WHERE id = 'art_original'",
    "INSERT OR REPLACE INTO artifacts SELECT * FROM artifacts WHERE id = 'art_original'",
])
def test_delta_rejects_post_baseline_mutations(db, tmp_path, capsys, mutation):
    ArtifactStore(db).create(artifact_id="art_original", kind="test", title="test", content="ok")
    baseline = tmp_path / "baseline"
    artifact_export.main(_args(db, baseline))
    manifest, _ = _read_batches(baseline)
    with db.conn() as conn:
        conn.execute(mutation)
    delta = tmp_path / "delta"
    with pytest.raises(SystemExit, match="1"):
        artifact_export.main(_args(db, delta, "--since-watermark", manifest["watermark"]))
    assert "append-only export invalid" in capsys.readouterr().err
    assert not delta.exists()


@pytest.mark.parametrize("column, bad_value", [("sha256", "0" * 64), ("size_bytes", 99)])
def test_export_integrity_failure_does_not_publish_partial_batch(db, tmp_path, capsys, column, bad_value):
    store = ArtifactStore(db)
    for artifact_id in ("good", "z_corrupt"):
        store.create(artifact_id=artifact_id, kind="test", title="test", content="ok")
    with db.conn() as conn:
        conn.execute(f"UPDATE artifacts SET {column} = ? WHERE id = 'z_corrupt'", (bad_value,))
    out = tmp_path / "out"
    with pytest.raises(SystemExit, match="1"):
        artifact_export.main(_args(db, out))
    assert "artifact 'z_corrupt': stored size or SHA-256 does not match" in capsys.readouterr().err
    assert not out.exists()
