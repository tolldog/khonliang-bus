"""Operator-only SQLite export for moving legacy Bus artifacts to Store."""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import sqlite3
import tempfile
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

_BATCH_ROWS = 100
_IMPORT_FIELDS = (
    "id", "kind", "title", "producer", "session_id", "trace_id", "content_type",
    "sha256", "ttl", "created_at",
)


@dataclass(frozen=True)
class Watermark:
    rowid: int
    mutation_seq: int
    row_count: int

    def __str__(self) -> str:
        return f"{self.rowid}:{self.mutation_seq}:{self.row_count}"

    @classmethod
    def parse(cls, value: str) -> Watermark:
        try:
            mark = cls(*(int(part) for part in value.split(":")))
            if all(0 <= n < 2**63 for n in (mark.rowid, mark.mutation_seq, mark.row_count)):
                return mark
        except (TypeError, ValueError):
            pass
        raise argparse.ArgumentTypeError("expected a watermark from manifest.json (rowid:mutation_seq:row_count)")


def _watermark(conn: sqlite3.Connection, since: Watermark | None) -> Watermark:
    rowid = conn.execute("SELECT COALESCE(MAX(rowid), 0) FROM artifacts").fetchone()[0]
    seq = conn.execute("SELECT COALESCE(MAX(seq), 0) FROM artifact_export_mutations").fetchone()[0]
    if since is not None:
        mutation = conn.execute(
            "SELECT artifact_id, action FROM artifact_export_mutations WHERE seq > ? ORDER BY seq LIMIT 1",
            (since.mutation_seq,),
        ).fetchone()
        if mutation is not None:
            raise ValueError(
                f"append-only export invalid: {mutation['action']} of {mutation['artifact_id']!r} "
                "after the baseline snapshot; reconcile before importing the delta"
            )
        prefix_count = conn.execute("SELECT COUNT(*) FROM artifacts WHERE rowid <= ?", (since.rowid,)).fetchone()[0]
        if rowid < since.rowid or seq < since.mutation_seq or prefix_count != since.row_count:
            raise ValueError("watermark no longer matches the database; use the original, uncompacted source")
    count = conn.execute("SELECT COUNT(*) FROM artifacts").fetchone()[0]
    return Watermark(rowid, seq, count)


def _import_row(source: sqlite3.Row) -> dict:
    columns = dict(source)
    row = {key: columns.pop(key) for key in _IMPORT_FIELDS}
    content = columns.pop("content")
    raw = content.encode("utf-8") if isinstance(content, str) else content
    size = columns.pop("size_bytes")
    if len(raw) != size or hashlib.sha256(raw).hexdigest() != row["sha256"]:
        raise ValueError(f"artifact {row['id']!r}: stored size or SHA-256 does not match content")
    row.update(
        size=size,
        content_b64=base64.b64encode(raw).decode("ascii"),
        metadata=json.loads(columns.pop("metadata")),
        source_artifacts=json.loads(columns.pop("source_artifacts")),
    )
    if columns:
        row["extra"] = {
            key: {"$sqlite_blob_b64": base64.b64encode(value).decode("ascii")}
            if isinstance(value, bytes) else value
            for key, value in columns.items()
        }
    return row


def _export_snapshot(
    conn: sqlite3.Connection,
    out: Path,
    after_id: str | None,
    limit: int | None,
    since: Watermark | None,
) -> dict:
    conn.execute("BEGIN")
    watermark = _watermark(conn, since)
    predicates = ["rowid > ?"] if since is not None else []
    params: list[int | str] = [since.rowid] if since is not None else []
    count = total_bytes = 0
    last_id = after_id
    high_water_id = None
    batches = []
    has_more = False
    while True:
        clauses = predicates + (["id COLLATE BINARY > ?"] if last_id is not None else [])
        values = params + ([last_id] if last_id is not None else [])
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        if limit is not None and count == limit:
            has_more = conn.execute(f"SELECT 1 FROM artifacts{where} LIMIT 1", values).fetchone() is not None
            break
        page_size = _BATCH_ROWS if limit is None else min(_BATCH_ROWS, limit - count)
        page = conn.execute(
            f"SELECT * FROM artifacts{where} ORDER BY id COLLATE BINARY LIMIT ?", (*values, page_size),
        )
        source = page.fetchone()
        if source is None:
            page.close()
            break
        filename = f"batch-{len(batches) + 1:06d}.jsonl"
        digest = hashlib.sha256()
        batch_count = batch_bytes = 0
        first_id = source["id"]
        with (out / filename).open("wb") as batch:
            while source is not None:
                row = _import_row(source)
                line = (json.dumps(row, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")
                batch.write(line)
                digest.update(line)
                batch_count += 1
                batch_bytes += row["size"]
                last_id = high_water_id = row["id"]
                source = page.fetchone()
        page.close()
        count += batch_count
        total_bytes += batch_bytes
        batches.append({
            "file": filename, "sha256": digest.hexdigest(), "count": batch_count,
            "total_bytes": batch_bytes, "first_id": first_id, "last_id": last_id,
        })
        if batch_count < page_size:
            break
    return {
        "format_version": 1,
        "count": count,
        "high_water_id": high_water_id,
        "watermark": str(watermark),
        "after_id": after_id,
        "since_watermark": str(since) if since is not None else None,
        "has_more": has_more,
        "total_bytes": total_bytes,
        "batches": batches,
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True, help="Path to the migrated Bus SQLite database")
    parser.add_argument("--out", type=Path, required=True, help="New or empty output directory")
    parser.add_argument("--after-id", help="Resume after this ID in SQLite BINARY sort order")
    parser.add_argument("--limit", type=int, help="Export at most this many rows (default: all)")
    parser.add_argument("--since-watermark", type=Watermark.parse, help="Export only rows added after this manifest watermark")
    args = parser.parse_args(argv)
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be positive")
    try:
        # Stage privately beside the destination so that a failed integrity check
        # or interrupted export never publishes incomplete batches as usable.
        uri = args.db.resolve().as_uri() + "?mode=ro"
        with tempfile.TemporaryDirectory(dir=args.out.parent, prefix=".artifact-export-") as temp:
            staging = Path(temp)
            with closing(sqlite3.connect(uri, uri=True)) as conn:
                conn.row_factory = sqlite3.Row
                manifest = _export_snapshot(conn, staging, args.after_id, args.limit, args.since_watermark)
            (staging / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
            staging.rename(args.out)
    except (OSError, sqlite3.Error, ValueError) as exc:
        parser.exit(1, f"artifact export failed: {exc}\n")


if __name__ == "__main__":
    main()
