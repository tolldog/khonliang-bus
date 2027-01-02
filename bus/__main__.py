"""Entry point: python -m bus [--port 8787] [--db data/bus.db]

Binds a Unix domain socket at ``~/.khonliang/bus.sock`` (local, default) AND a
TCP listener (remote / transition), serving the same bus. See
``docs/bus-transport-contract.md`` (fr_khonliang-bus_aa5b25cf).
"""

import argparse
import json
import asyncio
import contextlib
import logging
import logging.handlers
import os
import signal
import socket
import stat
import sys
from pathlib import Path

import uvicorn

from bus.auth import TOKEN_FILE_ENV, bearer_matches, load_or_create_server_token, resolve_token_path
from bus.origin_tokens import DEFAULT_ORIGIN_TOKEN_DIR
from bus.server import create_app

logger = logging.getLogger("bus")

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


def _resolve_tcp(args) -> tuple[str, int] | None:
    """(host, port) to bind for TCP, or None if TCP is disabled.

    ``--edge-listen`` (or ``KHONLIANG_BUS_LISTEN``) overrides --host/--port."""
    listen = getattr(args, "edge_listen", os.environ.get("KHONLIANG_BUS_LISTEN"))
    if listen is not None:
        if listen.strip().lower() in {"off", "none", ""}:
            return None
        host, sep, port = listen.rpartition(":")
        if not sep or not host or not port.isascii() or not port.isdecimal() or not 1 <= int(port) <= 65535:
            raise SystemExit("bus: edge.listen requires host:port (use [address]:port for IPv6)")
        if host.startswith("[") and host.endswith("]"):
            host = host[1:-1]
        return (host, int(port))
    return (args.host, args.port)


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
    for internal self-calls. Prefer TCP (a real URL); in UDS-only mode advertise
    the socket so agents reach a LIVE listener instead of a dead port. (UDS-only
    requires UDS-capable agents — bus-lib Phase 2, fr_khonliang-bus-lib_042279e2.)"""
    if tcp is not None:
        host, port = tcp
        host = {"0.0.0.0": "localhost", "::": "::1"}.get(host, host)
        return f"http://[{host}]:{port}" if ":" in host else f"http://{host}:{port}"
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
    parser.add_argument("--host", default="127.0.0.1", help="TCP bind address (default: loopback)")
    parser.add_argument("--edge-listen", default=os.environ.get("KHONLIANG_BUS_LISTEN"),
                        help="edge.listen host:port override (env: KHONLIANG_BUS_LISTEN)")
    parser.add_argument("--edge-routes-mode", choices=("warn", "enforce"),
                        default=os.environ.get("KHONLIANG_BUS_EDGE_ROUTES_MODE", "warn"),
                        help="edge.routes.mode (env: KHONLIANG_BUS_EDGE_ROUTES_MODE)")
    parser.add_argument("--trace-payload-capture", action="store_true",
                        default=_env_bool("KHONLIANG_BUS_TRACE_PAYLOAD_CAPTURE"),
                        help="Persist raw arguments and errors in traces and dead letters (off by default)")
    parser.add_argument("--db", default="data/bus.db")
    parser.add_argument(
        "--origin-token-dir",
        default=os.environ.get("KHONLIANG_BUS_ORIGIN_TOKEN_DIR", str(DEFAULT_ORIGIN_TOKEN_DIR)),
        help="Origin token directory (env: KHONLIANG_BUS_ORIGIN_TOKEN_DIR).",
    )
    parser.add_argument(
        "--ws-auth",
        choices=("warn", "enforce"),
        default=os.environ.get("KHONLIANG_BUS_WS_AUTH", "warn"),
        help="Agent WebSocket authentication mode (env: KHONLIANG_BUS_WS_AUTH; default: warn).",
    )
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
    # Default safe (redacted) because the bus binds 0.0.0.0 with no auth.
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
    # bug_khonliang-bus_bd5d7d30: the agent lifecycle routes require this token.
    parser.add_argument(
        "--token-file",
        default=None,
        help=(
            "Bus token file for the agent lifecycle routes (install, uninstall, "
            f"start, stop, restart). Default: env {TOKEN_FILE_ENV}, then "
            "~/.khonliang/bus.token. Created with mode 0600 on first start; "
            "the bus refuses to start if it is readable by group/other."
        ),
    )
    parser.add_argument(
        "--control-token-file",
        type=Path,
        default=os.environ.get("KHONLIANG_BUS_CONTROL_TOKEN_FILE") or None,
        help=(
            "Optional separate bus token file authorizing only start, stop and restart. "
            "Default: KHONLIANG_BUS_CONTROL_TOKEN_FILE."
        ),
    )
    args = parser.parse_args()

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

    tcp = _resolve_tcp(args)
    if args.edge_listen is None and args.host == "127.0.0.1":
        logger.warning(
            "bus: TCP is loopback-only by default; existing remote TCP clients require an explicit "
            "--edge-listen HOST:PORT (KHONLIANG_BUS_LISTEN) or --host"
        )
    try:
        toll_devices = json.loads(os.environ.get("KHONLIANG_BUS_TOLL_DEVICE_VERIFIERS", "{}"))
    except json.JSONDecodeError:
        parser.error("KHONLIANG_BUS_TOLL_DEVICE_VERIFIERS must be a JSON object")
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

    token_path = resolve_token_path(args.token_file)
    if token_path is None:
        raise SystemExit(f"bus: no home directory; pass --token-file or set {TOKEN_FILE_ENV}")
    try:
        bus_token = load_or_create_server_token(token_path)
    except OSError as e:
        raise SystemExit(f"bus: cannot prepare token file {token_path}: {e}")
    logger.info("bus: lifecycle routes require the token in %s", token_path)

    control_token = None
    if args.control_token_file is not None:
        control_token_path = args.control_token_file.expanduser()
        try:
            control_token = load_or_create_server_token(control_token_path)
        except OSError as e:
            raise SystemExit(f"bus: cannot prepare control token file {control_token_path}: {e}")
        if bearer_matches(f"Bearer {control_token}", bus_token):
            raise SystemExit("bus: --control-token-file must hold a distinct token")
        logger.info("bus: the token in %s allows only start, stop and restart", control_token_path)

    app = create_app(
        db_path=args.db,
        config={
            "bus_url": bus_url,
            "origin_token_dir": args.origin_token_dir,
            "ws_auth": args.ws_auth,
            "edge": {"routes": {"mode": args.edge_routes_mode}, "listen": args.edge_listen,
                     "toll_devices": toll_devices},
            "traces": {"payload_capture": args.trace_payload_capture},
            "async_results": {"payload_capture": _env_bool("KHONLIANG_BUS_ASYNC_RESULT_PAYLOAD_CAPTURE", True)},
            "provenance_disclose_full": args.provenance_disclose_full,
            # L0 fleet logging (empty string disables → agents spawn to DEVNULL).
            "agent_log_dir": log_dir or None,
            "agent_log_max_bytes": os.environ.get("KHONLIANG_BUS_LOG_MAX_BYTES", 50_000_000),
        },
        bus_token=bus_token,
        control_token=control_token,
    )
    asyncio.run(_serve(app, tcp, uds_path))


if __name__ == "__main__":
    main()
