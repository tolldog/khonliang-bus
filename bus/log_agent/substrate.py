"""Substrate adapter contract + the Phase-1 SQLite implementation.

The contract is deliberately tiny (ingest / query / status) so swapping the
substrate (Loki / Elastic / VictoriaLogs — Phase 2) is mechanical. The SQLite
implementation lives in its OWN db file (never the bus DB) so it survives bus
crashes and can be relocated later. Plain LIKE substring matching is
predictable and fast at single-host fleet volume; FTS5 is a Phase-2
optimization if volume ever demands it.
"""

from __future__ import annotations

import sqlite3
import time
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

    def __init__(self, db_path: str | Path, retention_days: float = 14.0):
        self.db_path = str(db_path)
        # Non-positive retention would put the cutoff at/after "now" and
        # silently delete every stored line — a data-loss foot-gun for a
        # misconfigured env var. Fall back to the default instead (Copilot).
        self.retention_days = float(retention_days) if float(retention_days) > 0 else 14.0
        # Timestamps, not a monotonic counter — drop_count_24h must mean the
        # last 24h, not "since startup" on a long-lived agent (codex R10).
        # Drops are rare (one per lost rotation generation); pruning on read
        # keeps this bounded.
        self._drop_times: list[float] = []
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
        con = sqlite3.connect(self.db_path)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA journal_mode=WAL")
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
        clauses = ["ts >= ?"]
        params: list[Any] = [float(since)]
        if until is not None:
            clauses.append("ts <= ?")
            params.append(float(until))
        if agent_id:
            clauses.append("agent_id = ?")
            params.append(agent_id)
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
