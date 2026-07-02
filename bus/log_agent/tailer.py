"""File tailer for the L0 agent log files — the forwarding correctness core.

Rules (docs/log-agent-design.md, from the adversarial design review):
- The offset only ever advances to the last ``\\n``; a partial tail line is
  carried to the next sweep, never ingested as a fragment (▸R10).
- On inode change (the bus's rotate-at-start renamed the file), the OLD file's
  ``[offset, EOF)`` remainder is drained from ``<name>.log.1`` BEFORE resetting
  to the new file at 0 — otherwise a supervisor restart during a log-agent
  outage silently drops the whole unforwarded backlog (▸R1).
- Same inode with ``size < offset`` → copytruncate rotation; reset to 0.
- Parse failure never drops a line (fallback ``ts=ingest-time, level=None``).
"""

from __future__ import annotations

import logging
import re
import threading
import time
import urllib.parse
from datetime import datetime
from pathlib import Path

from bus.log_agent.substrate import LogRecord, SqliteSubstrate

logger = logging.getLogger(__name__)

#: Per-file read cap per sweep. A huge backlog (log-agent outage, chatty
#: agent) must not be slurped in one shot — bounded memory and short sweeps
#: matter most exactly when the log path is under stress (Copilot). Progress
#: is incremental: the offset advances each sweep until the backlog drains.
MAX_SWEEP_BYTES = 8 * 1024 * 1024

#: Matches the fleet-standard ``%(asctime)s %(name)s %(levelname)s ...`` shape.
_LINE_RE = re.compile(
    r"^(?P<ts>\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?)\s+\S+\s+"
    r"(?P<level>DEBUG|INFO|WARNING|ERROR|CRITICAL)\b"
)


def _agent_id_from_filename(name: str) -> str:
    """Invert the bus's percent-encoded ``_log_file_name`` mapping."""
    stem = name[:-4] if name.endswith(".log") else name
    if stem == "%":
        # The empty-id sentinel. A literal "%" agent encodes to "%25", so a
        # bare "%" is outside the encoder's image — without this case,
        # unquote() would merge both onto "%" and break the bijection.
        return ""
    return urllib.parse.unquote(stem)


def _parse_line(line: str, agent_id: str, now: float) -> LogRecord:
    m = _LINE_RE.match(line)
    ts = now
    level = None
    if m:
        level = m.group("level")
        try:
            raw_ts = m.group("ts").replace(",", ".").replace("T", " ")
            ts = datetime.fromisoformat(raw_ts).timestamp()
        except ValueError:
            ts = now
    return LogRecord(ts=ts, agent_id=agent_id, level=level, message=line)


class Tailer:
    """Poll-based tailer over ``<log_dir>/*.log`` with persisted offsets."""

    def __init__(self, log_dir: str | Path, substrate: SqliteSubstrate):
        self.log_dir = Path(log_dir)
        self.substrate = substrate
        # Serializes sweeps: the background loop (via to_thread) and an
        # on-demand self_test sweep would otherwise race the read-offset →
        # ingest+commit window and double-ingest the same lines.
        self._lock = threading.Lock()

    def sweep(self) -> int:
        """One pass over every log file; returns lines ingested."""
        with self._lock:
            total = 0
            if not self.log_dir.is_dir():
                return 0
            for path in sorted(self.log_dir.glob("*.log")):
                try:
                    total += self._sweep_file(path)
                except OSError as e:
                    # One unreadable file must not stall the rest of the fleet.
                    logger.warning("tail %s failed: %s", path.name, e)
            return total

    def _sweep_file(self, path: Path) -> int:
        agent_id = _agent_id_from_filename(path.name)
        st = path.stat()
        stored = self.substrate.get_offset(str(path))
        records: list[LogRecord] = []

        if stored is None:
            # Fresh substrate (first install, or substrate.db lost): a
            # pre-existing .log.1 is pre-rotation backlog this substrate has
            # never seen — drain it or those outage-era lines are silently
            # unrecoverable (codex R9). No duplicate risk: no history exists
            # to duplicate against. An over-cap backlog stores the ROTATED
            # file's (inode, offset), which the inode-change branch below
            # picks up next sweep and keeps draining.
            rotated = path.parent / (path.name + ".1")
            if rotated.exists():
                rot_ino = rotated.stat().st_ino
                new_off, backlog, eof = self._read_complete_lines(
                    rotated, 0, agent_id, drain_to_eof=True
                )
                if not eof:
                    return self.substrate.ingest_with_offset(
                        backlog, str(path), rot_ino, new_off
                    )
                records.extend(backlog)
            inode, offset = st.st_ino, 0
        else:
            inode, offset = stored
            if inode != st.st_ino:
                # Rotated (rename): drain the old inode's remainder from .log.1
                # BEFORE resetting, else the unforwarded backlog is lost (▸R1).
                backlog, eof, drain_off = self._drain_rotated(path, inode, offset, agent_id)
                if not eof:
                    # Over-cap backlog: stay on the old inode and continue
                    # next sweep — the fresh file waits its turn (bounded
                    # memory beats one giant sweep).
                    return self.substrate.ingest_with_offset(
                        backlog, str(path), inode, drain_off
                    )
                records.extend(backlog)
                inode, offset = st.st_ino, 0
            elif st.st_size < offset:
                # Same inode, shrunk: copytruncate-style rotation.
                offset = 0

        new_offset, fresh, _ = self._read_complete_lines(path, offset, agent_id)
        records.extend(fresh)
        if not records and stored == (inode, new_offset):
            return 0
        # ONE transaction for content + offset: a crash between separate
        # ingest and set_offset commits would re-read and duplicate these
        # lines on the next sweep (crash-safe forwarding, codex).
        return self.substrate.ingest_with_offset(records, str(path), inode, new_offset)

    def _drain_rotated(
        self, path: Path, old_inode: int, offset: int, agent_id: str
    ) -> tuple[list[LogRecord], bool, int]:
        """-> (records, drained_to_eof, new_offset). ``drained_to_eof`` False
        means the cap was hit — the caller persists ``new_offset`` against the
        OLD inode and continues next sweep."""
        rotated = path.parent / (path.name + ".1")
        try:
            if rotated.stat().st_ino != old_inode:
                # A different (older) rotation generation — the backlog is gone.
                self.substrate.record_drop()
                return [], True, 0
        except OSError:
            self.substrate.record_drop()
            return [], True, 0
        new_off, records, eof = self._read_complete_lines(
            rotated, offset, agent_id, drain_to_eof=True
        )
        return records, eof, new_off

    def _read_complete_lines(
        self, path: Path, offset: int, agent_id: str, *, drain_to_eof: bool = False
    ) -> tuple[int, list[LogRecord], bool]:
        """Read up to MAX_SWEEP_BYTES from ``offset``, stopping at the LAST
        newline (▸R10) — unless draining a rotated file AT EOF, where a
        trailing fragment is a complete-enough last line (no more writes
        coming). Returns (new_offset, records, hit_eof)."""
        with open(path, "rb") as f:
            f.seek(offset)
            chunk = f.read(MAX_SWEEP_BYTES)
        eof = len(chunk) < MAX_SWEEP_BYTES
        if not chunk:
            return offset, [], True
        if drain_to_eof and eof:
            consumed = len(chunk)
        else:
            last_nl = chunk.rfind(b"\n")
            if last_nl >= 0:
                consumed = last_nl + 1
            elif not eof:
                # A single line larger than the cap: split it rather than
                # never advancing (a stalled tailer loses everything after).
                consumed = len(chunk)
            else:
                return offset, [], eof  # partial line still growing — carry it
        now = time.time()
        # Blank lines are kept — "never drops a line" is literal: multi-line
        # output with intentional blank separators must reconstruct from
        # log_query exactly as written (codex R2).
        records = [
            _parse_line(raw.decode("utf-8", errors="replace"), agent_id, now)
            for raw in chunk[:consumed].splitlines()
        ]
        return offset + consumed, records, eof
