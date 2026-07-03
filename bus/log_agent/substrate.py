"""Substrate adapter contract + the Phase-1 SQLite implementation.

The contract is deliberately tiny (ingest / query / status) so swapping the
substrate (Loki / Elastic / VictoriaLogs — Phase 2) is mechanical. The SQLite
implementation lives in its OWN db file (never the bus DB) so it survives bus
crashes and can be relocated later. Plain LIKE substring matching is
predictable and fast at single-host fleet volume; FTS5 is a Phase-2
optimization if volume ever demands it.
"""

from __future__ import annotations

import os
import sqlite3
import time
import urllib.parse
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass
class LogRecord:
    ts: float
    agent_id: str
    level: str | None
    message: str


class SqliteSubstrate:
    """SQLite-backed log store + tail-offset persistence."""

    substrate_type = "sqlite"

    def __init__(
        self,
        db_path: str | Path,
        retention_days: float = 14.0,
        read_only: bool = False,
    ):
        self.db_path = str(db_path)
        # Read-only is the STRUCTURAL form of "no degradation below" (design
        # ▸D2): the distill layer opens mode=ro so it cannot write, corrupt, or
        # lock out the writer — DDL and retention are writer-only concerns.
        self.read_only = read_only
        # Non-positive retention would put the cutoff at/after "now" and
        # silently delete every stored line — a data-loss foot-gun for a
        # misconfigured env var. Fall back to the default instead (Copilot).
        self.retention_days = float(retention_days) if float(retention_days) > 0 else 14.0
        # Timestamps, not a monotonic counter — drop_count_24h must mean the
        # last 24h, not "since startup" on a long-lived agent (codex R10).
        # Drops are rare (one per lost rotation generation); pruning on read
        # keeps this bounded.
        self._drop_times: list[float] = []
        if read_only:
            # No mkdir, no DDL, no retention: a reader must leave zero marks.
            # A missing db simply fails per-call connect → reported unreachable.
            return
        # The agent may start before the bus has written any L0 file (fresh
        # deployment) — sqlite can't create a db in a missing directory.
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        with self._conn() as c:
            c.executescript(
                """
                CREATE TABLE IF NOT EXISTS log_lines (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts          REAL NOT NULL,
                    agent_id    TEXT NOT NULL,
                    level       TEXT,
                    message     TEXT NOT NULL,
                    ingested_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_log_lines_lookup
                    ON log_lines(agent_id, ts);
                -- Fleet-wide window seeks + the distill window COUNT (▸D4):
                -- (agent_id, ts) can't serve a fleet-wide ts range, so without
                -- this "O(n) streaming" would really be O(table). Writer-owned
                -- DDL — a read-only connection can't create it.
                CREATE INDEX IF NOT EXISTS idx_log_lines_ts
                    ON log_lines(ts);
                -- Tail bookkeeping lives WITH the data so offset and content
                -- can't diverge across restarts.
                CREATE TABLE IF NOT EXISTS tail_offsets (
                    path   TEXT PRIMARY KEY,
                    inode  INTEGER NOT NULL,
                    offset INTEGER NOT NULL
                );
                """
            )
        self.enforce_retention()

    @contextmanager
    def _conn(self):
        # sqlite3's own context manager commits but never CLOSES — this one does
        # both (the BusDB idiom), so per-call connections can't accumulate.
        if self.read_only:
            # mode=ro URI: enforced by sqlite, not by discipline. Skip the WAL
            # pragma — changing journal mode is a write; the writer already set
            # WAL, which supports concurrent readers.
            uri = f"file:{urllib.parse.quote(os.path.abspath(self.db_path))}?mode=ro"
            con = sqlite3.connect(uri, uri=True)
        else:
            con = sqlite3.connect(self.db_path)
            con.execute("PRAGMA journal_mode=WAL")
        con.row_factory = sqlite3.Row
        try:
            yield con
            con.commit()
        finally:
            con.close()

    # -- contract --

    def ingest(self, records: list[LogRecord]) -> int:
        if not records:
            return 0
        with self._conn() as c:
            self._insert_records(c, records)
        return len(records)

    def ingest_with_offset(
        self, records: list[LogRecord], path: str, inode: int, offset: int
    ) -> int:
        """Ingest AND advance the tail offset in ONE transaction.

        A crash between a separate ingest and set_offset would re-read and
        duplicate the same lines on the next sweep — content and offset must
        commit together or not at all."""
        with self._conn() as c:
            self._insert_records(c, records)
            c.execute(
                "INSERT INTO tail_offsets (path, inode, offset) VALUES (?, ?, ?) "
                "ON CONFLICT(path) DO UPDATE SET inode = excluded.inode, offset = excluded.offset",
                (path, inode, offset),
            )
        return len(records)

    @staticmethod
    def _insert_records(c: sqlite3.Connection, records: list[LogRecord]) -> None:
        if not records:
            return
        now = time.time()
        c.executemany(
            "INSERT INTO log_lines (ts, agent_id, level, message, ingested_at) "
            "VALUES (?, ?, ?, ?, ?)",
            [(r.ts, r.agent_id, r.level, r.message, now) for r in records],
        )

    def query(
        self,
        *,
        agent_id: str | None = None,
        since: float = 0.0,
        until: float | None = None,
        level: str | None = None,
        pattern: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        clauses, params = self._window_clauses(since, until, agent_id)
        if level:
            clauses.append("level = ?")
            params.append(level.upper())
        if pattern:
            # Substring match, escaped so user input can't inject wildcards.
            esc = pattern.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            clauses.append("message LIKE ? ESCAPE '\\'")
            params.append(f"%{esc}%")
        params.append(max(1, min(int(limit), 5000)))
        with self._conn() as c:
            rows = c.execute(
                # id ASC within a ts bucket: parse-fallback batches (whole
                # tracebacks) share one ts, and id DESC would return the stack
                # bottom-to-top (codex R11). Buckets stay newest-first.
                f"SELECT ts, agent_id, level, message FROM log_lines "
                f"WHERE {' AND '.join(clauses)} ORDER BY ts DESC, id ASC LIMIT ?",
                params,
            ).fetchall()
        return [dict(r) for r in rows]

    @staticmethod
    def _window_clauses(
        since: float, until: float | None, agent_id: str | None
    ) -> tuple[list[str], list[Any]]:
        clauses = ["ts >= ?"]
        params: list[Any] = [float(since)]
        if until is not None:
            clauses.append("ts <= ?")
            params.append(float(until))
        if agent_id:
            clauses.append("agent_id = ?")
            params.append(agent_id)
        return clauses, params

    def scan(
        self,
        *,
        since: float,
        until: float | None = None,
        agent_id: str | None = None,
        max_rows: int = 200_000,
        batch: int = 5_000,
    ) -> Iterator[dict[str, Any]]:
        """Bulk window read for the distill layer, ascending by ``id`` with
        ``id`` exposed (design ▸D2). ``id`` — not ``(ts, id)`` — is the
        load-bearing order: per-agent, id order IS file order, whereas ts
        mixes parsed asctime with per-sweep ingest time and can sort a
        split traceback's halves apart. The window filter still applies on ts.

        - Over-cap window: yields the NEWEST ``max_rows`` rows — a naive
          ascending cap would keep the oldest slice and silently drop the
          recent incident data the caller is after (▸D1). The caller detects
          truncation via ``count()`` vs rows seen.
        - Chunked keyset pagination, a fresh short-lived read transaction per
          batch (▸D3) — one long streamed read transaction would pin WAL
          checkpoint truncation while the log agent ingests on 0.5s sweeps.
          Chunking gives up snapshot isolation across batches, fine for
          append-only rows bounded by ``until``.

        ``query()`` stays the bounded debugging surface; this is the bulk read.
        """
        max_rows = int(max_rows)
        if max_rows <= 0:
            # OFFSET max(0, -1) would quietly behave like max_rows=1 (codex).
            return
        clauses, params = self._window_clauses(since, until, agent_id)
        where = " AND ".join(clauses)
        # Seed BOTH bounds in one snapshot: the start id (the max_rows-th
        # newest row; none there ⇒ the window fits — scan all) AND the frozen
        # top id. Without the frozen ceiling, an open-ended `until` under
        # sustained ingest keeps matching `id > last_id` for rows appended
        # AFTER the seed — the scan would exceed max_rows and chase the
        # writer's tail (codex P2).
        with self._conn() as c:
            top = c.execute(
                f"SELECT MAX(id) AS m FROM log_lines WHERE {where}", params
            ).fetchone()
            max_id = top["m"]
            if max_id is None:
                return  # empty window
            row = c.execute(
                f"SELECT id FROM log_lines WHERE {where} "
                f"ORDER BY id DESC LIMIT 1 OFFSET ?",
                [*params, max_rows - 1],
            ).fetchone()
        last_id = (row["id"] - 1) if row is not None else 0
        batch = max(1, int(batch))
        while True:
            with self._conn() as c:
                rows = c.execute(
                    f"SELECT id, ts, agent_id, level, message FROM log_lines "
                    f"WHERE {where} AND id > ? AND id <= ? ORDER BY id LIMIT ?",
                    [*params, last_id, max_id, batch],
                ).fetchall()
            if not rows:
                return
            last_id = rows[-1]["id"]
            yield from (dict(r) for r in rows)
            if len(rows) < batch:
                return

    def count(
        self,
        *,
        since: float,
        until: float | None = None,
        agent_id: str | None = None,
    ) -> int:
        """Window row count (distill's ``raw_line_count``); rides
        ``idx_log_lines_ts`` fleet-wide, ``(agent_id, ts)`` per-agent (▸D4)."""
        clauses, params = self._window_clauses(since, until, agent_id)
        with self._conn() as c:
            row = c.execute(
                f"SELECT COUNT(*) AS n FROM log_lines WHERE {' AND '.join(clauses)}",
                params,
            ).fetchone()
        return int(row["n"])

    def status(self) -> dict[str, Any]:
        try:
            with self._conn() as c:
                row = c.execute(
                    "SELECT MAX(ingested_at) AS last_ingest, COUNT(*) AS n FROM log_lines"
                ).fetchone()
            last = row["last_ingest"]
            return {
                "substrate_type": self.substrate_type,
                "reachable": True,
                "line_count": row["n"],
                "last_ingest_ts": last,
                "ingest_lag_s": (time.time() - last) if last else None,
                "drop_count_24h": self._drops_in_window(),
                "retention_window_s": int(self.retention_days * 86400),
            }
        except sqlite3.Error as e:
            return {"substrate_type": self.substrate_type, "reachable": False, "error": str(e)}

    def enforce_retention(self) -> int:
        cutoff = time.time() - self.retention_days * 86400
        with self._conn() as c:
            cur = c.execute("DELETE FROM log_lines WHERE ts < ?", (cutoff,))
            return cur.rowcount

    def record_drop(self, n: int = 1) -> None:
        """Diagnostic counter for dropped lines — e.g. a rotated backlog
        overwritten or vanished before the tailer could drain it."""
        self._drop_times.extend([time.time()] * n)

    def _drops_in_window(self, window_s: float = 86400.0) -> int:
        cutoff = time.time() - window_s
        self._drop_times = [t for t in self._drop_times if t >= cutoff]
        return len(self._drop_times)

    # -- tail offsets (used by the tailer) --

    def get_offset(self, path: str) -> tuple[int, int] | None:
        with self._conn() as c:
            row = c.execute(
                "SELECT inode, offset FROM tail_offsets WHERE path = ?", (path,)
            ).fetchone()
        return (row["inode"], row["offset"]) if row else None

    def set_offset(self, path: str, inode: int, offset: int) -> None:
        with self._conn() as c:
            c.execute(
                "INSERT INTO tail_offsets (path, inode, offset) VALUES (?, ?, ?) "
                "ON CONFLICT(path) DO UPDATE SET inode = excluded.inode, offset = excluded.offset",
                (path, inode, offset),
            )
