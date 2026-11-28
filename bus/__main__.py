"""Entry point: python -m bus [--port 8787] [--db data/bus.db]

Binds a Unix domain socket at ``~/.khonliang/bus.sock`` and a TCP listener
at ``127.0.0.1:8787`` by default, serving the same bus. See
``docs/bus-transport-contract.md`` (fr_khonliang-bus_aa5b25cf).
"""

import argparse
import asyncio
import contextlib
import ipaddress
import logging
import logging.handlers
import os
import signal
import socket
import stat
import sys
from pathlib import Path

import uvicorn

from bus.server import create_app

logger = logging.getLogger("bus")

DEFAULT_TCP_HOST = "127.0.0.1"

try:
    DEFAULT_SOCK_PATH: Path | None = Path.home() / ".khonliang" / "bus.sock"
except (RuntimeError, OSError):  # pragma: no cover - no resolvable home
    DEFAULT_SOCK_PATH = None


def _env_bool(name: str, default: bool = False) -> bool:
    """Parse a boolean env var (``1`` / ``true`` / ``yes`` / ``on`` truthy)."""
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _resolve_tcp(host: str | None, port: int) -> tuple[str, int] | None:
    """Resolve the TCP bind; non-loopback addresses require an explicit --host.

    ``KHONLIANG_BUS_LISTEN`` overrides the port and may select a loopback
    address. A non-loopback address must match --host. ``off``/``none``/empty
    disables TCP entirely (UDS-only).
    """
    listen = os.environ.get("KHONLIANG_BUS_LISTEN")
    if listen is not None:
        if listen.strip().lower() in {"off", "none", ""}:
            return None
        listen_host, _, listen_port = listen.rpartition(":")
        if listen_host:
            if listen_host != host and listen_host.lower() != "localhost":
                try:
                    loopback = ipaddress.ip_address(listen_host).is_loopback
                except ValueError:
                    loopback = False
                if not loopback:
                    raise SystemExit(
                        f"bus: KHONLIANG_BUS_LISTEN host {listen_host!r} requires "
                        f"an explicit matching --host {listen_host}"
                    )
            host = listen_host
        port = int(listen_port)
    return (host or DEFAULT_TCP_HOST, port)


def _clear_stale_socket(sock_path: Path) -> None:
    """Reclaim a dead bus socket, but never delete anything we can't prove is one.

    Only a path that IS a socket and gives a definitive ``ConnectionRefused``
    (no listener) is unlinked. A non-socket file, a live listener, or an
    ambiguous probe error (permission/timeout) makes the bus refuse to start
    rather than silently deleting something — unlinking a misconfigured ``--uds``
    that points at a real file would be data loss."""
    if not sock_path.exists():
        return
    if not stat.S_ISSOCK(sock_path.stat().st_mode):
        raise SystemExit(
            f"bus: {sock_path} exists and is not a socket; refusing to overwrite it"
        )
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    probe.settimeout(0.5)
    try:
        probe.connect(str(sock_path))
    except ConnectionRefusedError:
        sock_path.unlink(missing_ok=True)  # dead socket from a crashed bus
        return
    except OSError as e:
        raise SystemExit(
            f"bus: cannot probe existing socket {sock_path}: {e}; refusing to start"
        )
    else:
        raise SystemExit(
            f"bus: another bus is already listening on {sock_path}; refusing to start"
        )
    finally:
        probe.close()


def _validate_binds(tcp: tuple[str, int] | None, uds_path: Path | None) -> None:
    """Reject bind combinations that can't work yet.

    UDS-only (TCP disabled) is refused until agents are UDS-capable: internal
    callers (``_start_process`` forwards bus_url as ``--bus``; the orchestrator
    builds ``f'{bus_url}/v1/request'``) still assume an HTTP base URL, so a
    ``unix://`` self-URL would break autostart/lazy launches and flow dispatch.
    Lift this once bus-lib Phase 2 (fr_khonliang-bus-lib_042279e2) lands."""
    if tcp is None and uds_path is None:
        raise SystemExit("bus: both UDS and TCP disabled — nothing to bind")
    if tcp is None:
        raise SystemExit(
            "bus: UDS-only mode (TCP disabled) requires UDS-capable agents — "
            "bus-lib Phase 2 (fr_khonliang-bus-lib_042279e2) is not yet available. "
            "Keep TCP enabled (dual-bind) for now."
        )


def _resolve_self_url(tcp: tuple[str, int] | None, uds_path: Path | None) -> str:
    """The bus's own address, handed to spawned agents (as ``--bus``) and used
    for internal self-calls. Prefer TCP, using the effective listen host or
    same-family loopback for a wildcard bind. In UDS-only mode advertise the
    socket so agents reach a live listener. (UDS-only requires UDS-capable
    agents — bus-lib Phase 2, fr_khonliang-bus-lib_042279e2.)"""
    if tcp is not None:
        host, port = tcp
        if host == "0.0.0.0":
            host = DEFAULT_TCP_HOST
        elif ":" in host:
            if ipaddress.IPv6Address(host).is_unspecified:
                host = "::1"
            host = f"[{host}]"
        return f"http://{host}:{port}"
    if uds_path is not None:
        return f"unix://{uds_path}"
    return "http://localhost:8787"


async def _run_dual_bind(servers, uds_server, uds_path: Path | None) -> None:
    """Serve all listeners; abort if ANY fails to bind (no partial-bind state).

    uvicorn's ``serve()`` returns (doesn't raise) on a bind failure, so a bare
    ``gather`` would keep the surviving listener and leave the bus half-bound —
    a silent degradation that breaks the discovery contract. Instead: wait for
    every listener to come up, and if one exits before all are started, tear the
    rest down and fail startup."""
    # Each uvicorn server captures process-wide SIGINT/SIGTERM (flipping only its
    # OWN should_exit); with two servers the last-registered handler wins, so a
    # signal would stop just one listener and gather() would hang. Disable
    # per-server capture and install ONE handler that stops them all.
    for s in servers:
        s.capture_signals = contextlib.nullcontext
    loop = asyncio.get_running_loop()

    def _stop_all() -> None:
        for s in servers:
            s.should_exit = True

    installed_sigs = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _stop_all)
            installed_sigs.append(sig)
        except (NotImplementedError, ValueError, RuntimeError):  # pragma: no cover
            pass  # non-Unix loop / not main thread — best effort

    task_of = {s: asyncio.create_task(s.serve()) for s in servers}
    active = list(servers)
    try:
        while not all(s.started for s in active):
            for s in list(active):
                if task_of[s].done() and not s.started:
                    # This listener's serve() returned before startup → bind
                    # failed. UDS is OPTIONAL: degrade to the remaining listeners
                    # (TCP keeps serving) rather than aborting. TCP is required,
                    # so its failure is fatal.
                    if s is uds_server:
                        logger.warning("bus: UDS bind failed; continuing without it (TCP only)")
                        active.remove(s)
                    else:
                        raise SystemExit("bus: TCP listener failed to bind; aborting startup")
            if not active:
                raise SystemExit("bus: no listener could bind; aborting startup")
            if all(s.started for s in active):
                break
            await asyncio.sleep(0.05)
        await asyncio.gather(*(task_of[s] for s in active))  # all up — run until they stop
    finally:
        for sig in installed_sigs:
            with contextlib.suppress(ValueError, NotImplementedError):
                loop.remove_signal_handler(sig)
        for s in servers:
            s.should_exit = True
        await asyncio.gather(*task_of.values(), return_exceptions=True)
        # Remove the socket ("socket exists = bus running") — but ONLY if OUR
        # server bound it. A UDS bind that lost a concurrent start race (never
        # .started) belongs to the winner; deleting it would black-hole the live
        # bus.
        if uds_server is not None and uds_server.started and uds_path is not None:
            uds_path.unlink(missing_ok=True)


async def _serve(app, tcp: tuple[str, int] | None, uds_path: Path | None) -> None:
    """Run the bus on TCP and/or UDS concurrently (one app, shared state)."""
    # log_config=None: leave logging to OUR root config instead of uvicorn's
    # dictConfig, whose logger tree doesn't propagate to root — without this,
    # ASGI stack traces / startup errors / access lines would bypass bus.log
    # and the L0 debugging floor would miss exactly the failures it exists for.
    # With no handlers of their own, uvicorn's loggers propagate to root
    # (stderr + the rotating bus.log handler).
    servers = []
    uds_server = None
    if tcp is not None:
        host, port = tcp
        servers.append(uvicorn.Server(uvicorn.Config(app, host=host, port=port, log_level="info", log_config=None)))
        logger.info("bus: TCP listener on %s:%d", host, port)
    if uds_path is not None:
        uds_server = uvicorn.Server(uvicorn.Config(app, uds=str(uds_path), log_level="info", log_config=None))
        servers.append(uds_server)
        logger.info("bus: UDS listener on %s", uds_path)
    await _run_dual_bind(servers, uds_server, uds_path)


def _setup_file_logging(raw_log_dir: str | None) -> str:
    """Prepare the L0 log dir and attach the bus.log handler; return the
    effective log dir ("" = file logging disabled).

    Failure semantics follow the design invariant (no layer may degrade the one
    below it): an unusable DIRECTORY disables everything (agent files can't be
    written either), but a bus.log-only failure (e.g. bus.log is a directory or
    an unwritable file) merely skips the bus's own handler — per-agent files in
    the still-usable dir keep working. The bus owns the bus.log handle, so a
    RotatingFileHandler is safe here (unlike the agent files, whose fds the
    children own)."""
    log_dir = raw_log_dir.strip() if raw_log_dir else ""
    if not log_dir:
        return ""
    try:
        log_dir_path = Path(log_dir).expanduser()
        log_dir_path.mkdir(parents=True, exist_ok=True)
    except OSError as e:
        logger.warning("bus: log dir %s unusable (%s); file logging disabled", log_dir, e)
        return ""
    try:
        handler = logging.handlers.RotatingFileHandler(
            log_dir_path / "bus.log", maxBytes=50_000_000, backupCount=1
        )
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(name)s %(levelname)s %(message)s")
        )
        logging.getLogger().addHandler(handler)
    except OSError as e:
        logger.warning("bus: bus.log unavailable (%s); agent logs unaffected", e)
    return log_dir


def main():
    parser = argparse.ArgumentParser(description="khonliang-bus agent platform")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument(
        "--host",
        help=f"TCP bind address (default: {DEFAULT_TCP_HOST}; required for non-loopback).",
    )
    parser.add_argument("--db", default="data/bus.db")
    parser.add_argument(
        "--uds",
        default=None,
        help=f"Unix domain socket path (default: {DEFAULT_SOCK_PATH}).",
    )
    parser.add_argument(
        "--log-dir",
        default=os.environ.get("KHONLIANG_BUS_LOG_DIR", "logs/agents"),
        help=(
            "Directory for per-agent log files (spawned agents' stdout+stderr) "
            "and the bus's own bus.log — the L0 debugging floor "
            "(docs/log-agent-design.md). Cwd-relative by default, like --db. "
            "Env: KHONLIANG_BUS_LOG_DIR. Pass an empty string to disable."
        ),
    )
    parser.add_argument(
        "--no-uds",
        action="store_true",
        help="Disable the UDS listener (TCP only).",
    )
    # fr_khonliang-bus_aa096048: opt-in disclosure for the provenance HTTP route.
    # Redact by default because the HTTP listener has no authentication.
    # Local-trusted hosts opt in via either flag or env var; the env-var path
    # is operationally cleaner for systemd-managed deployments (drop a line
    # in /etc/khonliang/*.env instead of editing ExecStart).
    parser.add_argument(
        "--provenance-disclose-full",
        action="store_true",
        default=_env_bool("KHONLIANG_BUS_PROVENANCE_DISCLOSE_FULL"),
        help=(
            "Disclose unredacted process metadata "
            "(cwd, executable, config, commit_sha, branch) on "
            "GET /v1/agent/{id}/provenance. Defaults to redacted; "
            "set this flag (or env KHONLIANG_BUS_PROVENANCE_DISCLOSE_FULL=1) "
            "on local-trusted hosts where the bus listener is not "
            "reachable from untrusted networks."
        ),
    )
    args = parser.parse_args()
    tcp = _resolve_tcp(args.host, args.port)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
        stream=sys.stderr,
    )

    # The bus's OWN log joins the L0 floor at <log_dir>/bus.log so bus crashes
    # are debuggable from the same place as agent crashes. RotatingFileHandler
    # (the bus owns this handle, so in-process rotation is safe — unlike the
    # agent files, whose fds the children own). Guarded: an unwritable dir
    # skips the handler; stderr/systemd logging is unaffected either way.
    log_dir = _setup_file_logging(args.log_dir)

    # Absolutize a custom --uds: bus_url (unix://<path>) is forwarded to spawned
    # agents launched under their OWN cwd, so a relative path would resolve to a
    # different socket than the bus bound.
    uds_path: Path | None = None if args.no_uds else (
        Path(args.uds).expanduser().resolve() if args.uds else DEFAULT_SOCK_PATH
    )

    if uds_path is not None:
        try:
            uds_path.parent.mkdir(parents=True, exist_ok=True)
            _clear_stale_socket(uds_path)
        except OSError as e:
            # No writable/resolvable home (containers, read-only fs): degrade to
            # TCP rather than refusing to boot. _clear_stale_socket raises
            # SystemExit (not OSError) for its intentional refusals, so those
            # still propagate. If TCP is also off, _validate_binds errors below.
            logger.warning("bus: cannot prepare UDS at %s (%s); UDS disabled", uds_path, e)
            uds_path = None

    _validate_binds(tcp, uds_path)  # refuse unusable combos

    bus_url = _resolve_self_url(tcp, uds_path)

    app = create_app(
        db_path=args.db,
        config={
            "bus_url": bus_url,
            "provenance_disclose_full": args.provenance_disclose_full,
            # L0 fleet logging (empty string disables → agents spawn to DEVNULL).
            "agent_log_dir": log_dir or None,
            "agent_log_max_bytes": os.environ.get("KHONLIANG_BUS_LOG_MAX_BYTES", 50_000_000),
        },
    )
    asyncio.run(_serve(app, tcp, uds_path))


if __name__ == "__main__":
    main()
