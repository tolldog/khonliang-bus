"""L0 fleet logging: per-agent log files written by the bus
(fr_khonliang-bus_70862caa PR 1, docs/log-agent-design.md).

Contract under test: spawned agents' stdout+stderr land in
<agent_log_dir>/<agent_id>.log; a log-layer failure NEVER breaks the spawn
(falls back to DEVNULL); rotation happens at start and is best-effort; the
parent closes its fd copy immediately; children run unbuffered.
"""

from __future__ import annotations

import errno
import os
import sys
import time
from pathlib import Path

import pytest

from bus.db import BusDB
from bus.server import BusServer


def _bus(tmp_path, **cfg) -> BusServer:
    db = BusDB(str(tmp_path / "bus.db"))
    return BusServer(db, config={"bus_url": "http://localhost:9999", **cfg})


def _install_echo(db: BusDB, agent_id: str, tmp_path) -> None:
    """Install a real tiny agent that prints to stdout AND stderr, then exits."""
    script = tmp_path / "echo_agent.py"
    script.write_text(
        "import sys\n"
        "print('hello-stdout', flush=False)\n"          # unbuffered env must flush this
        "print('hello-stderr', file=sys.stderr)\n"
    )
    db.install_agent(
        agent_id=agent_id, agent_type="test", command=sys.executable,
        args=[str(script)], cwd=str(tmp_path), config=str(tmp_path / "c.yaml"),
    )


def _wait_exit(bus: BusServer, agent_id: str, timeout: float = 10.0) -> None:
    proc = bus._processes[agent_id]
    deadline = time.time() + timeout
    while proc.poll() is None and time.time() < deadline:
        time.sleep(0.05)


def test_spawn_writes_stdout_and_stderr_to_agent_log(tmp_path):
    log_dir = tmp_path / "logs"
    bus = _bus(tmp_path, agent_log_dir=str(log_dir))
    _install_echo(bus.db, "a1", tmp_path)

    result = bus.start_agent("a1")
    assert result["status"] == "started"
    _wait_exit(bus, "a1")

    content = (log_dir / "a1.log").read_text()
    assert "hello-stdout" in content   # PYTHONUNBUFFERED got the block-buffered line out
    assert "hello-stderr" in content   # stderr merged into the same file


def test_log_dir_none_falls_back_to_devnull(tmp_path):
    """No agent_log_dir config → exactly today's behavior (spawn succeeds)."""
    bus = _bus(tmp_path)  # no agent_log_dir
    assert bus._agent_log_dir is None
    _install_echo(bus.db, "a1", tmp_path)
    assert bus.start_agent("a1")["status"] == "started"
    _wait_exit(bus, "a1")


def test_unusable_log_dir_never_breaks_spawn(tmp_path):
    """The invariant's hard edge: a broken log layer must not degrade agent
    launch below DEVNULL. A file where the dir should be → warn + disabled."""
    blocker = tmp_path / "not-a-dir"
    blocker.write_text("occupied")
    bus = _bus(tmp_path, agent_log_dir=str(blocker / "logs"))  # mkdir will fail
    assert bus._agent_log_dir is None  # disabled at init, not exploded

    _install_echo(bus.db, "a1", tmp_path)
    assert bus.start_agent("a1")["status"] == "started"  # spawn unaffected
    _wait_exit(bus, "a1")


def test_open_failure_falls_back_to_devnull(tmp_path, monkeypatch):
    """Per-agent open failure (dir vanished after init) → DEVNULL, spawn OK."""
    log_dir = tmp_path / "logs"
    bus = _bus(tmp_path, agent_log_dir=str(log_dir))
    import shutil
    shutil.rmtree(log_dir)
    log_dir.write_text("now a file")  # open() inside will now fail

    _install_echo(bus.db, "a1", tmp_path)
    assert bus.start_agent("a1")["status"] == "started"
    _wait_exit(bus, "a1")


def test_rotate_at_start_over_cap(tmp_path):
    log_dir = tmp_path / "logs"
    bus = _bus(tmp_path, agent_log_dir=str(log_dir), agent_log_max_bytes=1_000_000)
    log_dir.mkdir(exist_ok=True)
    big = log_dir / "a1.log"
    big.write_bytes(b"x" * 1_000_001)  # over the (floored) 1MB cap

    _install_echo(bus.db, "a1", tmp_path)
    assert bus.start_agent("a1")["status"] == "started"
    _wait_exit(bus, "a1")

    assert (log_dir / "a1.log.1").stat().st_size == 1_000_001  # rotated aside
    assert "hello-stdout" in (log_dir / "a1.log").read_text()  # fresh file in use


def test_no_rotation_under_cap(tmp_path):
    log_dir = tmp_path / "logs"
    bus = _bus(tmp_path, agent_log_dir=str(log_dir))
    log_dir.mkdir(exist_ok=True)
    (log_dir / "a1.log").write_text("previous run line\n")

    _install_echo(bus.db, "a1", tmp_path)
    bus.start_agent("a1")
    _wait_exit(bus, "a1")

    content = (log_dir / "a1.log").read_text()
    assert content.startswith("previous run line")  # appended, not truncated
    assert "hello-stdout" in content
    assert not (log_dir / "a1.log.1").exists()


def test_parent_does_not_hold_log_fd(tmp_path):
    """The child owns the only fd — the parent's copy is closed right after
    Popen, so supervisor paths that pop _processes directly can't leak."""
    log_dir = tmp_path / "logs"
    bus = _bus(tmp_path, agent_log_dir=str(log_dir))
    _install_echo(bus.db, "a1", tmp_path)
    bus.start_agent("a1")
    _wait_exit(bus, "a1")

    for fd_dir in ("/proc/self/fd", "/dev/fd"):
        try:
            descriptors = os.listdir(fd_dir)
        except (FileNotFoundError, NotADirectoryError, PermissionError):
            continue
        break
    else:
        pytest.skip("cannot enumerate open descriptors: no /proc/self/fd or /dev/fd")

    target = (log_dir / "a1.log").stat()
    for fd in descriptors:
        if not fd.isdecimal():
            continue
        try:
            opened = os.fstat(int(fd))
        except OSError as exc:
            if exc.errno != errno.EBADF:
                raise
            # listdir's own descriptor can appear, then close before fstat.
            continue
        # Compare file identity: macOS /dev/fd entries are not symlinks.
        assert not os.path.samestat(opened, target), f"parent still holds agent log fd {fd}"


def _cleanup_buslog_handlers():
    """Remove any bus.log handlers _setup_file_logging attached to the root
    logger so tests don't leak handlers into each other."""
    import logging
    root = logging.getLogger()
    for h in list(root.handlers):
        if isinstance(h, logging.handlers.RotatingFileHandler):
            root.removeHandler(h)
            h.close()


def test_setup_file_logging_happy_path(tmp_path):
    import bus.__main__ as busmain
    try:
        assert busmain._setup_file_logging(str(tmp_path / "logs")) == str(tmp_path / "logs")
        assert (tmp_path / "logs").is_dir()
    finally:
        _cleanup_buslog_handlers()


def test_setup_file_logging_empty_disables(tmp_path):
    import bus.__main__ as busmain
    assert busmain._setup_file_logging("") == ""
    assert busmain._setup_file_logging(None) == ""


def test_setup_file_logging_unusable_dir_disables(tmp_path):
    import bus.__main__ as busmain
    blocker = tmp_path / "f"
    blocker.write_text("x")
    assert busmain._setup_file_logging(str(blocker / "logs")) == ""


def test_buslog_only_failure_keeps_agent_logs(tmp_path):
    """A bus.log-only failure (bus.log is a directory) must not disable
    per-agent logging in a still-usable dir — no layer degrades the one below
    it (codex R1)."""
    import bus.__main__ as busmain
    log_dir = tmp_path / "logs"
    log_dir.mkdir()
    (log_dir / "bus.log").mkdir()  # RotatingFileHandler open fails; dir is fine
    try:
        assert busmain._setup_file_logging(str(log_dir)) == str(log_dir)  # NOT disabled
    finally:
        _cleanup_buslog_handlers()


def test_traversal_agent_id_stays_inside_log_dir(tmp_path):
    """A crafted agent_id with path separators must not become a write outside
    agent_log_dir (codex): the id is sanitized to a flat filename component."""
    log_dir = tmp_path / "logs"
    bus = _bus(tmp_path, agent_log_dir=str(log_dir))
    evil_id = "../../escape/pwned"
    _install_echo(bus.db, evil_id, tmp_path)

    assert bus.start_agent(evil_id)["status"] == "started"
    _wait_exit(bus, evil_id)

    assert not (tmp_path / "escape").exists()          # nothing wrote outside
    inside = list(log_dir.glob("*.log"))
    assert len(inside) == 1                            # one flat, sanitized file
    assert "hello-stdout" in inside[0].read_text()


def test_log_file_name_is_injective_and_flat():
    """The id→filename mapping must be injective for ALL ids (percent-encoding
    is bijective — no crafted id can collide with another's encoded form) and
    can never contain a separator or dot."""
    from bus.server import _log_file_name

    ids = [
        "researcher-primary",       # clean fleet id → itself
        "a/b", "a_b", "a%2Fb",      # the collision families from codex R3/R5
        "a_b-1b16b1df",             # crafted to look like a digest-suffixed name
        "..", ".", "", "a.b",
        "agent", "%",               # empty-id fallback must not collide with these
        "unicode-ключ",
    ]
    names = [_log_file_name(i) for i in ids]
    assert len(set(names)) == len(names)                 # injective across all
    assert _log_file_name("researcher-primary") == "researcher-primary"
    for n in names:
        assert "/" not in n and "\\" not in n and "." not in n  # flat, dotless


def test_sanitized_ids_do_not_collide(tmp_path):
    log_dir = tmp_path / "logs"
    bus = _bus(tmp_path, agent_log_dir=str(log_dir))
    log_dir.mkdir(exist_ok=True)

    f1 = bus._open_agent_log("a/b")
    f2 = bus._open_agent_log("a_b")
    f3 = bus._open_agent_log("researcher-primary")
    try:
        assert f1.name != f2.name                       # distinct files
        assert f3.name.endswith("researcher-primary.log")  # clean id untouched
    finally:
        for f in (f1, f2, f3):
            f.close()


def test_relative_log_dir_exported_absolute(tmp_path, monkeypatch):
    """A relative --log-dir must be absolutized before export — a spawned agent
    runs under its OWN cwd, where the relative path points elsewhere."""
    monkeypatch.chdir(tmp_path)
    bus = _bus(tmp_path, agent_log_dir="logs/agents")  # relative, the default
    assert bus._agent_log_dir is not None
    assert bus._agent_log_dir.is_absolute()
    assert bus._agent_log_dir == (tmp_path / "logs/agents").resolve()


def test_spawned_agent_inherits_log_dir_env(tmp_path):
    """The bus exports its ACTUAL --log-dir to children so consumers (the log
    agent tailing this very dir) need no per-install plumbing."""
    log_dir = tmp_path / "custom-logs"
    bus = _bus(tmp_path, agent_log_dir=str(log_dir))
    script = tmp_path / "env_agent.py"
    script.write_text("import os; print('DIR=' + os.environ.get('KHONLIANG_BUS_LOG_DIR', 'MISSING'))\n")
    bus.db.install_agent(agent_id="a1", agent_type="test", command=sys.executable,
                         args=[str(script)], cwd=str(tmp_path), config=str(tmp_path / "c.yaml"))

    bus.start_agent("a1")
    _wait_exit(bus, "a1")

    assert f"DIR={log_dir}" in (log_dir / "a1.log").read_text()


def test_agent_log_max_bytes_floor(tmp_path):
    bus = _bus(tmp_path, agent_log_dir=str(tmp_path / "logs"), agent_log_max_bytes=5)
    assert bus._agent_log_max_bytes == 1_000_000  # floored, not 5 bytes
    bus2 = _bus(tmp_path, agent_log_dir=str(tmp_path / "logs"), agent_log_max_bytes="junk")
    assert bus2._agent_log_max_bytes == 50_000_000  # bad value → default
