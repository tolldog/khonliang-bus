"""SQLite database layer for the bus service.

Schema from specs/bus-mcp/bus-agent-interaction.md. Tables split into:
  - Persistent: installed_agents, messages, sessions, traces
  - Runtime: registrations, skills, flows (rebuilt from agent re-registrations)
"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

WEBHOOK_REPLAY_RETENTION_SECONDS = 7 * 86400

#: Provenance authority for a learning, highest wins on merge (operator
#: confirmation outranks agent self-discovery) — fr_khonliang-bus_ffd4cf00.
_SOURCE_RANK = {"agent": 1, "harvest": 2, "feedback": 3, "operator": 4}


def _source_rank(source: str) -> int:
    return _SOURCE_RANK.get(source, 1)


SCHEMA = """
-- Persistent: what to start on boot
CREATE TABLE IF NOT EXISTS installed_agents (
    id           TEXT PRIMARY KEY,
    agent_type   TEXT NOT NULL,
    command      TEXT NOT NULL,
    args         TEXT NOT NULL,     -- JSON array
    cwd          TEXT NOT NULL,
    config       TEXT NOT NULL,     -- absolute path to agent config
    installed_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Runtime: who's running now (rebuilt on each boot)
--
-- launch_spec / launch_info are JSON-serialized shapes contributed by
-- bus-lib's register handshake (since khonliang-bus-lib PR #24). Used
-- by ``get_agent_provenance`` to surface canonical-vs-ad-hoc
-- registration state alongside ``installed_agents`` for
-- ``fr_khonliang-bus_aa096048``. Nullable for backward compatibility
-- with older bus-lib versions that don't send these fields.
CREATE TABLE IF NOT EXISTS registrations (
    id              TEXT PRIMARY KEY,
    agent_type      TEXT NOT NULL,
    callback_url    TEXT NOT NULL,
    pid             INTEGER NOT NULL,
    version         TEXT,
    launch_spec     TEXT,                              -- JSON: {executable, args, cwd, config}
    launch_info     TEXT,                              -- JSON: {started_at, commit_sha, branch, dirty}
    registered_at   TEXT NOT NULL DEFAULT (datetime('now')),
    last_heartbeat  TEXT NOT NULL DEFAULT (datetime('now')),
    status          TEXT NOT NULL DEFAULT 'healthy',
    type_routable   INTEGER NOT NULL DEFAULT 1
);

-- Persistent: per-agent welcome blobs, survive deregister + bus restart.
-- fr_khonliang-bus_f96722dd: bus-lib agents auto-publish their welcome
-- on register; cold-start LLMs query GET /v1/agents/<id>/welcome and
-- the bus_welcome super-skill consults this catalog. Most-recent-wins
-- on re-register (no version history; out of scope for v1).
CREATE TABLE IF NOT EXISTS welcomes (
    agent_id    TEXT PRIMARY KEY,
    welcome     TEXT NOT NULL,                              -- JSON
    updated_at  TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Runtime: skills per agent
CREATE TABLE IF NOT EXISTS skills (
    agent_id     TEXT NOT NULL,
    name         TEXT NOT NULL,
    description  TEXT,
    parameters   TEXT,
    since        TEXT,
    PRIMARY KEY (agent_id, name),
    FOREIGN KEY (agent_id) REFERENCES registrations(id) ON DELETE CASCADE
);

-- Runtime: collaborative flows
CREATE TABLE IF NOT EXISTS flows (
    name         TEXT PRIMARY KEY,
    declared_by  TEXT NOT NULL,
    description  TEXT,
    requires     TEXT,
    steps        TEXT NOT NULL,
    FOREIGN KEY (declared_by) REFERENCES registrations(id) ON DELETE CASCADE
);

-- Persistent: pub/sub messages
CREATE TABLE IF NOT EXISTS messages (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    topic        TEXT NOT NULL,
    payload      TEXT NOT NULL,
    source       TEXT NOT NULL,
    created_at   TEXT NOT NULL DEFAULT (datetime('now')),
    sequence     INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_messages_topic ON messages(topic, sequence);

-- A replay receipt and its event are committed in the same transaction.
CREATE TABLE IF NOT EXISTS webhook_receipts (
    digest BLOB PRIMARY KEY NOT NULL,
    received_at INTEGER NOT NULL
);

-- Supports list_topics()'s GROUP BY topic + MIN/MAX(created_at) +
-- ORDER BY last_fired_at DESC. Without this, GET /v1/topics scans
-- the entire ``messages`` table and slows down as the bus runs
-- longer (no pruning of old messages exists). Covering both columns
-- lets SQLite satisfy the per-topic min/max from the index alone.
CREATE INDEX IF NOT EXISTS idx_messages_topic_created
    ON messages(topic, created_at);

-- Persistent: subscriber ack tracking
CREATE TABLE IF NOT EXISTS subscriptions (
    subscriber_id TEXT NOT NULL,
    topic         TEXT NOT NULL,
    last_acked_id INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (subscriber_id, topic)
);

-- Persistent: dead letter queue
CREATE TABLE IF NOT EXISTS dead_letters (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    topic        TEXT NOT NULL,
    payload      TEXT NOT NULL,
    source       TEXT NOT NULL,
    agent_id     TEXT,
    operation    TEXT,
    error        TEXT,
    attempts     INTEGER NOT NULL DEFAULT 0,
    created_at   TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Persistent: sessions
CREATE TABLE IF NOT EXISTS sessions (
    id           TEXT PRIMARY KEY,
    agent_id     TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'active',
    public_ctx   TEXT,
    private_ctx  TEXT,
    created_at   TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at   TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Persistent: capability gap reports from agents
CREATE TABLE IF NOT EXISTS gaps (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_id     TEXT NOT NULL,
    operation    TEXT NOT NULL,
    reason       TEXT NOT NULL,
    context      TEXT,              -- JSON
    status       TEXT NOT NULL DEFAULT 'open',  -- open | reviewed | dismissed
    created_at   TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Persistent: structured agent feedback beyond hard gaps. Gaps remain for
-- backwards compatibility; feedback_reports is queryable by kind, area,
-- operation, severity, and de-duplicated fingerprint.
CREATE TABLE IF NOT EXISTS feedback_reports (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_id    TEXT NOT NULL,
    kind        TEXT NOT NULL,      -- gap | friction | suggestion
    operation   TEXT NOT NULL DEFAULT '',
    area        TEXT NOT NULL DEFAULT '',
    category    TEXT NOT NULL DEFAULT '',
    severity    TEXT NOT NULL DEFAULT '',
    message     TEXT NOT NULL,
    context     TEXT NOT NULL DEFAULT '{}',
    suggestion  TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL DEFAULT 'open',
    fingerprint TEXT NOT NULL,
    created_at  TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at  TEXT NOT NULL DEFAULT (datetime('now')),
    count       INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX IF NOT EXISTS idx_feedback_kind ON feedback_reports(kind, status, created_at);
CREATE INDEX IF NOT EXISTS idx_feedback_agent ON feedback_reports(agent_id, status, created_at);
CREATE INDEX IF NOT EXISTS idx_feedback_fingerprint ON feedback_reports(fingerprint, status);

-- Persistent: response evaluations (push-back, escalation)
CREATE TABLE IF NOT EXISTS evaluations (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    trace_id     TEXT NOT NULL,
    verdict      TEXT NOT NULL,     -- accept | push_back | escalate
    reason       TEXT,
    retry_with   TEXT,              -- JSON (extra context for push_back)
    created_at   TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Persistent: execution traces
CREATE TABLE IF NOT EXISTS trace_steps (
    trace_id     TEXT NOT NULL,
    step         INTEGER NOT NULL,
    agent_id     TEXT,
    operation    TEXT,
    args         TEXT,              -- JSON: original request args (for push-back replay)
    started_at   TEXT NOT NULL DEFAULT (datetime('now')),
    finished_at  TEXT,
    status       TEXT,
    duration_ms  INTEGER,
    error        TEXT,
    origin       TEXT,
    principal    TEXT,
    delivered_to TEXT,              -- authenticated agent principal
    PRIMARY KEY (trace_id, step)
);

-- Persistent: large outputs and durable evidence. Tool calls return artifact
-- IDs and bounded excerpts instead of inlining raw logs/diffs/files.
CREATE TABLE IF NOT EXISTS artifacts (
    id               TEXT PRIMARY KEY,
    kind             TEXT NOT NULL,
    title            TEXT NOT NULL,
    producer         TEXT NOT NULL DEFAULT '',
    session_id       TEXT NOT NULL DEFAULT '',
    trace_id         TEXT NOT NULL DEFAULT '',
    content_type     TEXT NOT NULL DEFAULT 'text/plain',
    size_bytes       INTEGER NOT NULL,
    sha256           TEXT NOT NULL,
    metadata         TEXT NOT NULL DEFAULT '{}',
    source_artifacts TEXT NOT NULL DEFAULT '[]',
    content          TEXT NOT NULL,
    created_at       TEXT NOT NULL DEFAULT (datetime('now')),
    ttl              TEXT
);

CREATE INDEX IF NOT EXISTS idx_artifacts_session ON artifacts(session_id, created_at);
CREATE INDEX IF NOT EXISTS idx_artifacts_kind ON artifacts(kind, created_at);
CREATE INDEX IF NOT EXISTS idx_artifacts_producer ON artifacts(producer, created_at);
-- Partial expression index that backs ArtifactStore._find_cached_distillation.
-- Without it, the JSON-extract predicates degrade to a scan over the
-- distillation set, which grows unbounded for forever-TTL entries.
CREATE INDEX IF NOT EXISTS idx_artifacts_distillation_cache
    ON artifacts (
        json_extract(source_artifacts, '$[0]'),
        json_extract(metadata, '$.mode'),
        json_extract(metadata, '$.purpose'),
        json_extract(metadata, '$.max_chars'),
        json_extract(metadata, '$.distiller_version')
    )
    WHERE kind = 'distillation' AND producer = 'bus';

-- Persistent per-(agent_type, role, model) operational learnings earned through
-- experience — loaded into an agent's system prompt on register (fr_khonliang-
-- bus_ffd4cf00). Keyed so a model swap (7B -> 32B) gets a clean slate.
CREATE TABLE IF NOT EXISTS learnings (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_type    TEXT NOT NULL,
    role          TEXT NOT NULL,
    model         TEXT NOT NULL,
    learning      TEXT NOT NULL,
    confidence    REAL NOT NULL DEFAULT 0.7,
    context       TEXT NOT NULL DEFAULT '',
    source        TEXT NOT NULL DEFAULT 'agent',  -- agent | operator | feedback | harvest
    created_at    TEXT NOT NULL DEFAULT (datetime('now')),
    last_seen     TEXT NOT NULL DEFAULT (datetime('now')),
    sample_count  INTEGER NOT NULL DEFAULT 1,
    UNIQUE(agent_type, role, model, learning)
);

CREATE INDEX IF NOT EXISTS idx_learnings_lookup
    ON learnings(agent_type, role, model, confidence DESC);
"""


class BusDB:
    """SQLite database for the bus service."""

    def __init__(self, db_path: str = "data/bus.db"):
        self.db_path = db_path
        self.trace_payload_capture = False
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _init_schema(self) -> None:
        with self.conn() as c:
            c.execute("BEGIN IMMEDIATE")
            tables = {row[0] for row in c.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('traces', 'trace_steps')"
            )}
            if tables == {"traces"}:
                c.execute("ALTER TABLE traces RENAME TO trace_steps")
            c.executescript(SCHEMA)
            c.execute("BEGIN IMMEDIATE")
            self._migrate_registration_columns(c)
            if "received_at" not in {row[1] for row in c.execute("PRAGMA table_info(webhook_receipts)")}:
                c.execute("ALTER TABLE webhook_receipts ADD COLUMN received_at INTEGER NOT NULL DEFAULT 0")
                c.execute("UPDATE webhook_receipts SET received_at = ?", (int(time.time()),))
            c.execute("CREATE INDEX IF NOT EXISTS idx_webhook_receipts_received ON webhook_receipts(received_at)")
            columns = {row[1] for row in c.execute("PRAGMA table_info(trace_steps)")}
            if "origin" not in columns:
                c.execute("ALTER TABLE trace_steps ADD COLUMN origin TEXT")
            if "principal" not in columns:
                c.execute("ALTER TABLE trace_steps ADD COLUMN principal TEXT")
            if "delivered_to" not in columns:
                c.execute("ALTER TABLE trace_steps ADD COLUMN delivered_to TEXT")
            if c.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'traces'").fetchone():
                # A rollback can recreate the legacy table while leaving
                # migrated traces intact. The forward table wins collisions.
                fields = (
                    "trace_id, step, agent_id, operation, args, started_at, finished_at, status, duration_ms, error"
                )
                legacy = {row[1] for row in c.execute("PRAGMA table_info(traces)")}
                for name in ("origin", "principal"):
                    if name in legacy:
                        fields += f", {name}"
                c.execute(f"INSERT OR IGNORE INTO trace_steps ({fields}) SELECT {fields} FROM traces")
                c.execute("DROP TABLE traces")

    @staticmethod
    def _migrate_registration_columns(c: sqlite3.Connection) -> None:
        """Extend runtime registrations without discarding older rows."""
        existing = {row[1] for row in c.execute("PRAGMA table_info(registrations)").fetchall()}
        if "launch_spec" not in existing:
            c.execute("ALTER TABLE registrations ADD COLUMN launch_spec TEXT")
        if "launch_info" not in existing:
            c.execute("ALTER TABLE registrations ADD COLUMN launch_info TEXT")
        if "type_routable" not in existing:
            c.execute("ALTER TABLE registrations ADD COLUMN type_routable INTEGER NOT NULL DEFAULT 1")
            # Old WebSocket rows have no proof of authentication.
            c.execute("UPDATE registrations SET type_routable = 0 WHERE callback_url LIKE 'ws://%'")

    @contextmanager
    def conn(self):
        con = sqlite3.connect(self.db_path)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA foreign_keys=ON")
        try:
            yield con
            con.commit()
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()

    # -- installed_agents --

    def install_agent(
        self,
        agent_id: str,
        agent_type: str,
        command: str,
        args: list[str],
        cwd: str,
        config: str,
    ) -> None:
        with self.conn() as c:
            c.execute(
                "INSERT OR REPLACE INTO installed_agents (id, agent_type, command, args, cwd, config) VALUES (?, ?, ?, ?, ?, ?)",
                (agent_id, agent_type, command, json.dumps(args), cwd, config),
            )

    def uninstall_agent(self, agent_id: str) -> bool:
        with self.conn() as c:
            r = c.execute("DELETE FROM installed_agents WHERE id = ?", (agent_id,))
            return r.rowcount > 0

    def get_installed_agents(self) -> list[dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute("SELECT * FROM installed_agents").fetchall()
            return [_row_to_dict(r) for r in rows]

    def get_installed_agent(self, agent_id: str) -> dict[str, Any] | None:
        with self.conn() as c:
            r = c.execute("SELECT * FROM installed_agents WHERE id = ?", (agent_id,)).fetchone()
            return _row_to_dict(r) if r else None

    # -- welcomes (per-agent welcome blobs, survive deregister) --
    #
    # fr_khonliang-bus_f96722dd: BaseAgent.start() forwards the agent's
    # welcome dict on register; bus persists it here. Cold-start LLMs +
    # the bus_welcome super-skill consume this catalog even after the
    # agent process exits.

    #: Maximum serialized size (bytes) we'll persist for a welcome blob.
    #: Welcomes are bounded editorial — typical real-world payloads from
    #: the 7 khonliang agents are well under 16 KB. The 256 KB ceiling
    #: leaves substantial headroom for richer future content while
    #: preventing a single misconfigured agent from bloating the welcomes
    #: table (or pinning bus memory) with multi-megabyte payloads.
    #: Closes Copilot R1 #4 on PR #37.
    MAX_WELCOME_BYTES = 256 * 1024

    def set_agent_welcome(self, agent_id: str, welcome: dict[str, Any]) -> None:
        """Upsert an agent's welcome blob. Most-recent-wins on re-register
        — no version history kept (out of scope for v1).

        The persisted blob is normalized to ``welcome["agent_id"] = agent_id``
        before serialization, so the stored content is always self-consistent
        with the primary key. If the caller passed a dict with a different
        ``agent_id`` inside (e.g. a misrouted POST from an operator override,
        or an agent self-publishing under one id but claiming another in its
        own welcome dict), we log a warning and overwrite. Closes Copilot PR
        #37 R2 — downstream fleet catalogs / cold-start LLMs can rely on
        ``stored_welcome["agent_id"] == row.agent_id``.

        Raises:
            ValueError: if the serialized welcome exceeds
                :attr:`MAX_WELCOME_BYTES`. Caller is responsible for
                logging and either rejecting the request (POST endpoint)
                or skipping persistence (WS / HTTP register paths, where
                an oversized welcome from one agent must not block
                registration of others).
        """
        # Normalize agent_id inside the welcome to match the primary key.
        # Copy first so we don't mutate the caller's dict.
        if welcome.get("agent_id") != agent_id:
            if "agent_id" in welcome:
                logger.warning(
                    "Welcome for agent_id=%r contained inconsistent "
                    "agent_id=%r; overwriting to match storage key.",
                    agent_id, welcome.get("agent_id"),
                )
            welcome = {**welcome, "agent_id": agent_id}
        encoded = json.dumps(welcome)
        encoded_len = len(encoded.encode("utf-8"))
        if encoded_len > self.MAX_WELCOME_BYTES:
            raise ValueError(
                f"welcome for agent_id={agent_id!r} is {encoded_len} bytes "
                f"(max {self.MAX_WELCOME_BYTES}); refusing to persist"
            )
        with self.conn() as c:
            c.execute(
                "INSERT INTO welcomes (agent_id, welcome, updated_at) "
                "VALUES (?, ?, datetime('now')) "
                "ON CONFLICT(agent_id) DO UPDATE SET "
                "welcome = excluded.welcome, updated_at = excluded.updated_at",
                (agent_id, encoded),
            )

    def delete_agent_welcome(self, agent_id: str) -> bool:
        """Delete an agent's persisted welcome. Returns True if a row was
        removed. Used to purge reserved-id rows (welcomes survive deregister,
        so this is the only way to clear them)."""
        with self.conn() as c:
            r = c.execute("DELETE FROM welcomes WHERE agent_id = ?", (agent_id,))
            return r.rowcount > 0

    def get_agent_welcome(self, agent_id: str) -> dict[str, Any] | None:
        """Return the persisted welcome plus the updated_at timestamp,
        or ``None`` if no welcome has ever been published for this agent_id.

        Shape: ``{welcome: dict | None, updated_at: str}`` — the wrapping
        is explicit so future fields (e.g. content_hash, content_type)
        can be added without breaking callers that assumed a bare blob.
        ``welcome`` is ``None`` if the stored row contains malformed JSON
        (defensive, exercised by ``test_welcome_with_corrupt_json_returns_none``);
        callers should treat that case as "row exists but content is
        unusable" rather than "no row".
        """
        with self.conn() as c:
            r = c.execute(
                "SELECT welcome, updated_at FROM welcomes WHERE agent_id = ?",
                (agent_id,),
            ).fetchone()
        if not r:
            return None
        try:
            parsed = json.loads(r["welcome"])
        except (json.JSONDecodeError, TypeError):
            parsed = None
        return {"welcome": parsed, "updated_at": r["updated_at"]}

    def list_agent_welcomes(self) -> list[dict[str, Any]]:
        """Enumerate every persisted welcome. Used by the bus_welcome
        super-skill to assemble a fleet-wide cold-start briefing.
        """
        with self.conn() as c:
            rows = c.execute(
                "SELECT agent_id, welcome, updated_at FROM welcomes "
                "ORDER BY agent_id"
            ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            try:
                parsed = json.loads(r["welcome"])
            except (json.JSONDecodeError, TypeError):
                parsed = None
            out.append({
                "agent_id": r["agent_id"],
                "welcome": parsed,
                "updated_at": r["updated_at"],
            })
        return out

    # -- registrations --

    def register_agent(
        self,
        agent_id: str,
        agent_type: str,
        callback_url: str,
        pid: int,
        version: str = "",
        skills: list[dict] | None = None,
        collaborations: list[dict] | None = None,
        launch_spec: dict | None = None,
        launch_info: dict | None = None,
        *,
        type_routable: bool = True,
    ) -> None:
        """Persist a runtime registration row.

        ``launch_spec`` and ``launch_info`` are the bus-lib register-handshake
        extension introduced by khonliang-bus-lib PR #24
        (``fr_khonliang-bus-lib_2cfc0de6`` / ``fr_khonliang-bus-lib_cccaa6a9``).
        Both are optional — older bus-lib versions don't send them, and the
        bus stores NULL in those rows. The provenance primitive
        (``get_agent_provenance``) downgrades gracefully when either is
        absent.
        """
        with self.conn() as c:
            c.execute(
                "INSERT OR REPLACE INTO registrations "
                "(id, agent_type, callback_url, pid, version, launch_spec, launch_info, type_routable) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    agent_id, agent_type, callback_url, pid, version,
                    json.dumps(launch_spec) if launch_spec is not None else None,
                    json.dumps(launch_info) if launch_info is not None else None,
                    type_routable,
                ),
            )
            # Rebuild skills for this agent
            c.execute("DELETE FROM skills WHERE agent_id = ?", (agent_id,))
            for skill in (skills or []):
                c.execute(
                    "INSERT INTO skills (agent_id, name, description, parameters, since) VALUES (?, ?, ?, ?, ?)",
                    (
                        agent_id,
                        skill["name"],
                        skill.get("description", ""),
                        json.dumps(skill.get("parameters", {})),
                        skill.get("since", ""),
                    ),
                )
            # Rebuild flows declared by this agent
            c.execute("DELETE FROM flows WHERE declared_by = ?", (agent_id,))
            if not type_routable:
                return
            for collab in collaborations or ():
                c.execute(
                    "INSERT INTO flows (name, declared_by, description, requires, steps) VALUES (?, ?, ?, ?, ?)",
                    (
                        collab["name"],
                        agent_id,
                        collab.get("description", ""),
                        json.dumps(collab.get("requires", [])),
                        json.dumps(collab.get("steps", [])),
                    ),
                )

    def deregister_agent(self, agent_id: str) -> bool:
        with self.conn() as c:
            c.execute("DELETE FROM skills WHERE agent_id = ?", (agent_id,))
            c.execute("DELETE FROM flows WHERE declared_by = ?", (agent_id,))
            r = c.execute("DELETE FROM registrations WHERE id = ?", (agent_id,))
            return r.rowcount > 0

    def heartbeat(self, agent_id: str) -> bool:
        with self.conn() as c:
            r = c.execute(
                "UPDATE registrations SET last_heartbeat = datetime('now'), status = 'healthy' WHERE id = ?",
                (agent_id,),
            )
            return r.rowcount > 0

    def set_agent_status(self, agent_id: str, status: str) -> None:
        with self.conn() as c:
            c.execute(
                "UPDATE registrations SET status = ? WHERE id = ?",
                (status, agent_id),
            )

    def set_agent_status_cas(
        self,
        agent_id: str,
        new_status: str,
        *,
        expected_status: str | None,
        expected_last_heartbeat: str | None,
        expected_pid: int | None,
    ) -> bool:
        """Compare-and-set the status: only update when the row still matches the
        ``(status, last_heartbeat, pid)`` the caller observed. Lets the liveness
        reconciler downgrade a row to stale/dead without clobbering a concurrent
        heartbeat or re-registration that landed between the read and the write
        (those run in the FastAPI threadpool while reconcile runs off-loop).
        ``IS`` is NULL-safe equality. Returns True iff a row was updated."""
        with self.conn() as c:
            cur = c.execute(
                "UPDATE registrations SET status = ? "
                "WHERE id = ? AND status IS ? AND last_heartbeat IS ? AND pid IS ?",
                (new_status, agent_id, expected_status, expected_last_heartbeat, expected_pid),
            )
            return cur.rowcount > 0

    def get_registrations(self) -> list[dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute("SELECT * FROM registrations").fetchall()
            return [_inflate_registration(r) for r in rows]

    def get_registration(self, agent_id: str) -> dict[str, Any] | None:
        with self.conn() as c:
            r = c.execute("SELECT * FROM registrations WHERE id = ?", (agent_id,)).fetchone()
            return _inflate_registration(r) if r else None

    def get_healthy_agent_for_type(self, agent_type: str) -> dict[str, Any] | None:
        """Find a healthy registered agent of the given type."""
        with self.conn() as c:
            r = c.execute(
                "SELECT * FROM registrations WHERE agent_type = ? AND status = 'healthy' AND type_routable = 1 "
                "ORDER BY last_heartbeat DESC LIMIT 1",
                (agent_type,),
            ).fetchone()
            return _row_to_dict(r) if r else None

    # -- skills --

    def get_skills(self, agent_id: str | None = None) -> list[dict[str, Any]]:
        with self.conn() as c:
            if agent_id:
                rows = c.execute("SELECT * FROM skills WHERE agent_id = ?", (agent_id,)).fetchall()
            else:
                rows = c.execute("SELECT * FROM skills").fetchall()
            return [_row_to_dict(r) for r in rows]

    # -- flows --

    def get_flows(self) -> list[dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute(
                "SELECT flows.* FROM flows JOIN registrations ON registrations.id = flows.declared_by "
                "WHERE registrations.type_routable = 1",
            ).fetchall()
            return [_row_to_dict(r) for r in rows]

    def get_flow(self, name: str) -> dict[str, Any] | None:
        with self.conn() as c:
            r = c.execute(
                "SELECT flows.* FROM flows JOIN registrations ON registrations.id = flows.declared_by "
                "WHERE flows.name = ? AND registrations.type_routable = 1",
                (name,),
            ).fetchone()
            return _row_to_dict(r) if r else None

    # -- messages (pub/sub) --

    def publish_message(self, topic: str, payload: Any, source: str) -> int:
        with self.conn() as c:
            return self._insert_message(c, topic, payload, source)

    def publish_webhook(self, topic: str, payload: Any, digest: bytes, *, enforce: bool) -> tuple[int | None, bool]:
        now = int(time.time())
        with self.conn() as c:
            c.execute("DELETE FROM webhook_receipts WHERE received_at < ?", (now - WEBHOOK_REPLAY_RETENTION_SECONDS,))
            replay = not c.execute(
                "INSERT INTO webhook_receipts (digest, received_at) VALUES (?, ?) ON CONFLICT(digest) DO NOTHING",
                (digest, now),
            ).rowcount
            if replay:
                if enforce:
                    return None, True
                c.execute("UPDATE webhook_receipts SET received_at = ? WHERE digest = ?", (now, digest))
            return self._insert_message(c, topic, payload, "github-webhook"), replay

    @staticmethod
    def _insert_message(c: sqlite3.Connection, topic: str, payload: Any, source: str) -> int:
        seq = c.execute(
            "SELECT COALESCE(MAX(sequence), 0) + 1 FROM messages WHERE topic = ?",
            (topic,),
        ).fetchone()[0]
        cursor = c.execute(
            "INSERT INTO messages (topic, payload, source, sequence) VALUES (?, ?, ?, ?)",
            (topic, json.dumps(payload), source, seq),
        )
        return cursor.lastrowid

    def get_messages(
        self, topic: str, after_id: int = 0, limit: int = 100
    ) -> list[dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute(
                "SELECT * FROM messages WHERE topic = ? AND id > ? ORDER BY id LIMIT ?",
                (topic, after_id, limit),
            ).fetchall()
            return [_row_to_dict(r) for r in rows]

    def ack_message(self, subscriber_id: str, topic: str, message_id: int) -> None:
        with self.conn() as c:
            c.execute(
                "INSERT OR REPLACE INTO subscriptions (subscriber_id, topic, last_acked_id) VALUES (?, ?, ?)",
                (subscriber_id, topic, message_id),
            )

    LIST_TOPICS_LIMIT_CAP = 1000

    @staticmethod
    def _glob_escape(value: str) -> str:
        """Escape SQLite ``GLOB`` metacharacters in a literal-match
        prefix. ``GLOB`` treats ``*``, ``?``, and ``[`` specially;
        bracket-escape each so the prefix matches verbatim. ``[`` is
        bracket-quoted as ``[[]`` so it doesn't open a character
        class. ``GLOB`` has no ``ESCAPE`` clause (unlike ``LIKE``),
        so this is the standard escape strategy."""
        out = []
        for c in value:
            if c in "*?[":
                out.append(f"[{c}]")
            else:
                out.append(c)
        return "".join(out)

    def list_topics(
        self, prefix: str = "", limit: int = 200,
    ) -> list[dict[str, Any]]:
        """Catalog every topic ever published with summary metadata.

        Mirrors the shape of the bus's other read surfaces
        (:meth:`get_skills` / :meth:`get_flows`, exposed on the
        server as ``GET /v1/skills`` / ``GET /v1/flows``) for the
        event surface so an MCP caller can introspect what's flowing
        on the bus without reading source. Closes the introspection-
        layer gap surfaced in dog_ce53165f and tracked by
        ``fr_bus_7b2d41d2``.

        Args:
            prefix: Optional namespace filter (e.g. ``"github."``).
                Case-sensitive literal-match — implemented with
                SQLite ``GLOB`` (case-sensitive without any global
                pragma) plus bracket-escaping of ``GLOB``
                metacharacters (``*``, ``?``, ``[``) so a prefix
                containing those characters matches verbatim rather
                than as a glob pattern. Empty matches all.
            limit: Cap on rows returned, ordered by ``last_fired_at``
                DESC so the most recently active topics come first.
                Clamped to ``[1, LIST_TOPICS_LIMIT_CAP]`` (1000) so the
                public ``GET /v1/topics`` endpoint can't be coerced
                into an unbounded scan via a very large or negative
                value (``LIMIT -1`` disables the limit in SQLite —
                explicitly defended against here).

        Each row is::

            {
                "topic": str,
                "count": int,                   # total messages on this topic
                "first_fired_at": str,          # earliest created_at
                "last_fired_at": str,           # most-recent created_at
                "producers": list[str],         # distinct source values, deduped
            }
        """
        try:
            limit_int = int(limit)
        except (TypeError, ValueError):
            limit_int = 200
        clamped_limit = max(1, min(limit_int, self.LIST_TOPICS_LIMIT_CAP))
        # Aggregate per-topic stats and producers in two stages so the
        # ``producers`` aggregate is built from the DISTINCT source set
        # only — not from every message on the topic. On a high-volume
        # topic (millions of messages, few distinct producers) a flat
        # ``GROUP_CONCAT`` over the full table produced a huge
        # intermediate string. The CTE narrows the inner aggregate to
        # the distinct sources first; the per-topic correlated
        # subquery joins them back. With ``idx_messages_topic_created``
        # each subquery is an indexed lookup.
        #
        # Producers come back as a real JSON array via
        # ``json_group_array`` rather than a separator-joined string.
        # That removes any in-band-separator collision risk —
        # ``PublishRequest.source`` is an unconstrained string, and an
        # earlier 0x1F-separator design could have corrupted the
        # producers list if a source value happened to contain that
        # byte. JSON array encoding sidesteps the entire class of
        # problem at zero readability cost on the consumer side.
        with self.conn() as c:
            sql = """
                WITH topic_stats AS (
                    SELECT topic,
                           COUNT(*) AS count,
                           MIN(created_at) AS first_fired_at,
                           MAX(created_at) AS last_fired_at
                    FROM messages
                    {where}
                    GROUP BY topic
                    ORDER BY last_fired_at DESC
                    LIMIT ?
                )
                SELECT t.topic,
                       t.count,
                       t.first_fired_at,
                       t.last_fired_at,
                       (SELECT json_group_array(s)
                          FROM (SELECT DISTINCT source AS s
                                  FROM messages
                                 WHERE topic = t.topic)) AS producers
                FROM topic_stats t
                ORDER BY t.last_fired_at DESC
            """
            params: list[Any] = []
            where = ""
            if prefix:
                where = "WHERE topic GLOB ? || '*'"
                params.append(self._glob_escape(prefix))
            params.append(clamped_limit)
            rows = c.execute(sql.format(where=where), params).fetchall()
            return [
                {
                    "topic": r["topic"],
                    "count": r["count"],
                    "first_fired_at": r["first_fired_at"],
                    "last_fired_at": r["last_fired_at"],
                    "producers": sorted(
                        json.loads(r["producers"]) if r["producers"] else []
                    ),
                }
                for r in rows
            ]

    def get_last_acked(self, subscriber_id: str, topic: str) -> int:
        with self.conn() as c:
            r = c.execute(
                "SELECT last_acked_id FROM subscriptions WHERE subscriber_id = ? AND topic = ?",
                (subscriber_id, topic),
            ).fetchone()
            return r[0] if r else 0

    def find_earliest_unacked(
        self, subscriber_id: str, topics: list[str] | None = None,
        min_id: int = 0,
    ) -> dict[str, Any] | None:
        """Return the earliest message the subscriber has not acked.

        Single-query replacement for per-topic loops. If ``topics`` is
        non-empty, restricts to those topics. Otherwise matches any.

        ``min_id`` is a per-call floor: the matcher requires
        ``m.id > MAX(last_acked_id, min_id)``. Used by
        ``Bus.wait_for_event`` to implement ``cursor='now'`` semantics
        — a fresh subscriber pinned to the current high-water mark
        won't replay backlog. Defaults to 0 (no floor) so existing
        replay-from-ack behaviour is unchanged.
        """
        with self.conn() as c:
            if topics:
                placeholders = ",".join("?" for _ in topics)
                sql = f"""
                    SELECT m.* FROM messages m
                    LEFT JOIN subscriptions s
                        ON s.subscriber_id = ? AND s.topic = m.topic
                    WHERE m.topic IN ({placeholders})
                      AND m.id > MAX(COALESCE(s.last_acked_id, 0), ?)
                    ORDER BY m.id ASC LIMIT 1
                """
                params: list[Any] = [subscriber_id, *topics, min_id]
            else:
                sql = """
                    SELECT m.* FROM messages m
                    LEFT JOIN subscriptions s
                        ON s.subscriber_id = ? AND s.topic = m.topic
                    WHERE m.id > MAX(COALESCE(s.last_acked_id, 0), ?)
                    ORDER BY m.id ASC LIMIT 1
                """
                params = [subscriber_id, min_id]
            r = c.execute(sql, params).fetchone()
            return _row_to_dict(r) if r else None

    def max_message_id(self) -> int:
        """Current high-water mark across all topics, or 0 when empty.

        Used by ``Bus.wait_for_event`` to snapshot the floor for
        ``cursor='now'`` callers so they skip pre-existing backlog.
        """
        with self.conn() as c:
            r = c.execute("SELECT MAX(id) FROM messages").fetchone()
            return (r[0] or 0) if r else 0

    def add_dead_letter(
        self,
        topic: str,
        payload: Any,
        source: str,
        agent_id: str = "",
        operation: str = "",
        error: str = "",
        attempts: int = 0,
    ) -> None:
        with self.conn() as c:
            c.execute(
                "INSERT INTO dead_letters (topic, payload, source, agent_id, operation, error, attempts) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (topic, json.dumps(payload) if self.trace_payload_capture else "null", source,
                 agent_id, operation, error if self.trace_payload_capture else None, attempts),
            )

    # -- sessions --

    def create_session(self, session_id: str, agent_id: str) -> None:
        with self.conn() as c:
            c.execute(
                "INSERT INTO sessions (id, agent_id, status) VALUES (?, ?, 'active')",
                (session_id, agent_id),
            )

    def get_session(self, session_id: str) -> dict[str, Any] | None:
        with self.conn() as c:
            r = c.execute("SELECT * FROM sessions WHERE id = ?", (session_id,)).fetchone()
            return _row_to_dict(r) if r else None

    def update_session(
        self,
        session_id: str,
        status: str | None = None,
        public_ctx: str | None = None,
        private_ctx: str | None = None,
    ) -> None:
        with self.conn() as c:
            parts = ["updated_at = datetime('now')"]
            params: list[Any] = []
            if status is not None:
                parts.append("status = ?")
                params.append(status)
            if public_ctx is not None:
                parts.append("public_ctx = ?")
                params.append(public_ctx)
            if private_ctx is not None:
                parts.append("private_ctx = ?")
                params.append(private_ctx)
            params.append(session_id)
            c.execute(f"UPDATE sessions SET {', '.join(parts)} WHERE id = ?", params)

    # -- traces --

    def record_trace_step(
        self,
        trace_id: str,
        step: int,
        agent_id: str = "",
        operation: str = "",
        args: dict | None = None,
        *,
        origin: str | None = None,
        principal: str | None = None,
        new_trace: bool = False,
    ) -> str:
        args_json = json.dumps(args) if self.trace_payload_capture and args is not None else None
        with self.conn() as c:
            if new_trace:
                # A caller's suggested trace ID must not overwrite a live or
                # completed trace; it may be used to identify a future parent.
                while not c.execute(
                    "INSERT INTO trace_steps (trace_id, step, agent_id, operation, args, origin, principal) "
                    "SELECT ?, ?, ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM trace_steps WHERE trace_id = ?)",
                    (trace_id, step, agent_id, operation, args_json, origin, principal, trace_id),
                ).rowcount:
                    trace_id = f"t-{uuid.uuid4().hex}"
            else:
                c.execute(
                    "INSERT OR REPLACE INTO trace_steps (trace_id, step, agent_id, operation, args, origin, principal) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (trace_id, step, agent_id, operation, args_json, origin, principal),
                )
        return trace_id

    def parent_trace_origin(self, trace_id: str, principal: str) -> str | None:
        with self.conn() as c:
            row = c.execute(
                "SELECT COALESCE(origin, 'unknown') AS origin FROM trace_steps "
                "WHERE trace_id = ? AND delivered_to = ? ORDER BY step DESC LIMIT 1",
                (trace_id, principal),
            ).fetchone()
        return row["origin"] if row else None

    def mark_trace_delivery(self, trace_id: str, step: int, principal: str) -> None:
        with self.conn() as c:
            c.execute(
                "UPDATE trace_steps SET delivered_to = ? WHERE trace_id = ? AND step = ?",
                (principal, trace_id, step),
            )

    def set_trace_step_origin(self, trace_id: str, step: int, origin: str) -> None:
        with self.conn() as c:
            c.execute(
                "UPDATE trace_steps SET origin = ? WHERE trace_id = ? AND step = ?",
                (origin, trace_id, step),
            )

    def finish_trace_step(
        self,
        trace_id: str,
        step: int,
        status: str,
        duration_ms: int,
        error: str = "",
    ) -> None:
        with self.conn() as c:
            c.execute(
                "UPDATE trace_steps SET finished_at = datetime('now'), status = ?, duration_ms = ?, error = ? WHERE trace_id = ? AND step = ?",
                (status, duration_ms, error if self.trace_payload_capture else None, trace_id, step),
            )

    def get_trace(self, trace_id: str) -> list[dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute(
                "SELECT * FROM trace_steps WHERE trace_id = ? ORDER BY step",
                (trace_id,),
            ).fetchall()
            return [_row_to_dict(r) for r in rows]


    # -- gaps --

    def report_gap(
        self,
        agent_id: str,
        operation: str,
        reason: str,
        context: dict | None = None,
    ) -> int:
        with self.conn() as c:
            c.execute(
                "INSERT INTO gaps (agent_id, operation, reason, context) VALUES (?, ?, ?, ?)",
                (agent_id, operation, reason, json.dumps(context or {})),
            )
            gap_id = c.execute("SELECT last_insert_rowid()").fetchone()[0]
        self.report_feedback(
            agent_id=agent_id,
            kind="gap",
            operation=operation,
            message=reason,
            context=context or {},
        )
        return gap_id

    def get_gaps(self, status: str = "open") -> list[dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute(
                "SELECT * FROM gaps WHERE status = ? ORDER BY created_at DESC",
                (status,),
            ).fetchall()
            return [_row_to_dict(r) for r in rows]

    def update_gap_status(self, gap_id: int, status: str) -> None:
        with self.conn() as c:
            c.execute("UPDATE gaps SET status = ? WHERE id = ?", (status, gap_id))

    # -- structured feedback --

    def report_feedback(
        self,
        *,
        agent_id: str,
        kind: str,
        message: str,
        operation: str = "",
        area: str = "",
        category: str = "",
        severity: str = "",
        context: dict | None = None,
        suggestion: str = "",
        fingerprint: str = "",
    ) -> dict[str, Any]:
        context = context or {}
        fingerprint = fingerprint or _feedback_fingerprint(
            agent_id=agent_id,
            kind=kind,
            operation=operation,
            area=area,
            category=category,
            message=message,
        )
        with self.conn() as c:
            existing = c.execute(
                """
                SELECT id, count FROM feedback_reports
                WHERE fingerprint = ? AND status = 'open'
                ORDER BY created_at DESC LIMIT 1
                """,
                (fingerprint,),
            ).fetchone()
            if existing:
                c.execute(
                    """
                    UPDATE feedback_reports
                    SET count = count + 1,
                        updated_at = datetime('now'),
                        context = ?,
                        suggestion = CASE WHEN ? != '' THEN ? ELSE suggestion END
                    WHERE id = ?
                    """,
                    (json.dumps(context), suggestion, suggestion, existing["id"]),
                )
                return {"feedback_id": existing["id"], "status": "deduped", "count": existing["count"] + 1}

            c.execute(
                """
                INSERT INTO feedback_reports (
                    agent_id, kind, operation, area, category, severity,
                    message, context, suggestion, fingerprint
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    agent_id,
                    kind,
                    operation,
                    area,
                    category,
                    severity,
                    message,
                    json.dumps(context),
                    suggestion,
                    fingerprint,
                ),
            )
            return {"feedback_id": c.execute("SELECT last_insert_rowid()").fetchone()[0], "status": "open", "count": 1}

    # -- learnings (fr_khonliang-bus_ffd4cf00) --

    def save_learning(
        self,
        *,
        agent_type: str,
        role: str,
        model: str,
        learning: str,
        confidence: float = 0.7,
        context: str = "",
        source: str = "agent",
    ) -> dict[str, Any]:
        """Persist a per-(agent_type, role, model) learning.

        Independent re-discovery of the SAME learning MERGES rather than
        duplicates: sample_count is bumped, last_seen refreshed, and confidence
        reinforced upward (max) — repeated discovery increases trust. Returns
        ``status`` 'saved' (new) or 'merged'."""
        confidence = max(0.0, min(1.0, float(confidence)))
        rank = _source_rank(source)
        with self.conn() as c:
            # Atomic upsert (no SELECT-then-write TOCTOU under concurrent
            # writers). Merge keeps the MOST-AUTHORITATIVE provenance — the
            # source-rank CASE upgrades an agent rule when an operator confirms
            # it and never downgrades on re-discovery. RETURNING sample_count
            # tells saved (1) from merged (>1) accurately.
            row = c.execute(
                """
                INSERT INTO learnings (agent_type, role, model, learning, confidence, context, source)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(agent_type, role, model, learning) DO UPDATE SET
                    sample_count = sample_count + 1,
                    last_seen = datetime('now'),
                    confidence = MAX(confidence, excluded.confidence),
                    context = CASE WHEN excluded.context != '' THEN excluded.context ELSE context END,
                    source = CASE WHEN ? >= (CASE source
                        WHEN 'operator' THEN 4 WHEN 'feedback' THEN 3 WHEN 'harvest' THEN 2 ELSE 1 END)
                        THEN excluded.source ELSE source END
                RETURNING sample_count
                """,
                (agent_type, role, model, learning, confidence, context, source, rank),
            ).fetchone()
            return {"status": "saved" if row["sample_count"] == 1 else "merged"}

    def get_learnings(
        self,
        agent_type: str,
        role_models: dict[str, str] | None = None,
        *,
        min_confidence: float = 0.0,
    ) -> dict[str, Any]:
        """Learnings for an agent scoped to its CURRENT model per role.

        ``role_models`` is the agent's ``{role: model}`` map. Only learnings for
        exactly those (role, model) pairs are returned — a model swap (7B -> 32B)
        never leaks the other model's rules (fr_khonliang-bus_ffd4cf00). Without
        the map the model can't be resolved, so nothing is returned (safe: never
        seed an agent with wrong-model instructions). Shape mirrors the
        register_ack ``learnings`` payload: ``{role: {model, rules[]}}``, rules
        sorted by confidence desc."""
        if not role_models:
            return {}
        result: dict[str, Any] = {}
        with self.conn() as c:
            for role, model in role_models.items():
                rows = c.execute(
                    """
                    SELECT learning, confidence, sample_count
                    FROM learnings
                    WHERE agent_type = ? AND role = ? AND model = ? AND confidence >= ?
                    ORDER BY confidence DESC, last_seen DESC
                    """,
                    (agent_type, role, model, min_confidence),
                ).fetchall()
                if rows:
                    result[role] = {
                        "model": model,
                        "rules": [
                            {"learning": r["learning"], "confidence": r["confidence"],
                             "sample_count": r["sample_count"]}
                            for r in rows
                        ],
                    }
        return result

    def list_learnings(
        self,
        *,
        agent_type: str = "",
        role: str = "",
        model: str = "",
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        """Flat, filterable listing (operator / visibility surface)."""
        clauses, params = [], []
        for col, val in (("agent_type", agent_type), ("role", role), ("model", model)):
            if val:
                clauses.append(f"{col} = ?")
                params.append(val)
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        params.append(int(limit))
        with self.conn() as c:
            rows = c.execute(
                f"SELECT agent_type, role, model, learning, confidence, context, source, "
                f"sample_count, created_at, last_seen FROM learnings {where} "
                f"ORDER BY last_seen DESC LIMIT ?",
                params,
            ).fetchall()
        return [dict(r) for r in rows]

    def get_feedback(
        self,
        *,
        agent_id: str = "",
        kind: str = "",
        status: str = "open",
        since: str = "",
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 200))
        clauses = []
        params: list[Any] = []
        if agent_id:
            clauses.append("agent_id = ?")
            params.append(agent_id)
        if kind:
            clauses.append("kind = ?")
            params.append(kind)
        if status:
            clauses.append("status = ?")
            params.append(status)
        if since:
            clauses.append("created_at >= ?")
            params.append(since)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.conn() as c:
            rows = c.execute(
                f"""
                SELECT * FROM feedback_reports {where}
                ORDER BY updated_at DESC, created_at DESC
                LIMIT ?
                """,
                (*params, limit),
            ).fetchall()
            return [_row_to_dict(r) for r in rows]

    # -- evaluations --

    def record_evaluation(
        self,
        trace_id: str,
        verdict: str,
        reason: str = "",
        retry_with: dict | None = None,
    ) -> int:
        with self.conn() as c:
            c.execute(
                "INSERT INTO evaluations (trace_id, verdict, reason, retry_with) VALUES (?, ?, ?, ?)",
                (trace_id, verdict, reason, json.dumps(retry_with or {})),
            )
            return c.execute("SELECT last_insert_rowid()").fetchone()[0]

    def get_evaluations(self, trace_id: str) -> list[dict[str, Any]]:
        with self.conn() as c:
            rows = c.execute(
                "SELECT * FROM evaluations WHERE trace_id = ? ORDER BY created_at",
                (trace_id,),
            ).fetchall()
            return [_row_to_dict(r) for r in rows]


def _row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    d = dict(row)
    # Parse JSON fields
    for key in (
        "args", "parameters", "requires", "steps", "payload", "context",
        "retry_with", "metadata", "source_artifacts",
    ):
        if key in d and isinstance(d[key], str):
            try:
                d[key] = json.loads(d[key])
            except (json.JSONDecodeError, TypeError):
                pass
    return d


def _inflate_registration(row: sqlite3.Row) -> dict[str, Any]:
    """Like ``_row_to_dict`` but also JSON-parses ``launch_spec`` /
    ``launch_info`` (added by ``fr_khonliang-bus_aa096048``).

    Kept as a separate helper so the generic ``_row_to_dict`` does not
    grow per-table knowledge for every JSON column added in the future.
    """
    d = _row_to_dict(row)
    for key in ("launch_spec", "launch_info"):
        raw = d.get(key)
        if isinstance(raw, str):
            try:
                d[key] = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                d[key] = None
        elif raw is None:
            d[key] = None
    return d


def _feedback_fingerprint(
    *,
    agent_id: str,
    kind: str,
    operation: str,
    area: str,
    category: str,
    message: str,
) -> str:
    parts = [
        agent_id.strip(),
        kind.strip(),
        operation.strip(),
        area.strip(),
        category.strip(),
        " ".join(message.lower().split())[:200],
    ]
    return "|".join(parts)
