"""Bus token: shared-secret auth for the agent lifecycle routes.

``POST /v1/install``, ``DELETE /v1/install/{id}`` and
``POST /v1/install/{id}/{start,stop,restart}`` set and run the command the bus
launches as its own user, so they require ``Authorization: Bearer <token>``
(bug_khonliang-bus_bd5d7d30). The token lives in a file readable only by the
bus's service user. Agents' installers and deploy tooling read that file.
A distinct optional token gives MCP adapters only start/stop/restart access.

Path resolution, shared by the bus and its clients:

1. an explicit path (``--token-file``),
2. ``KHONLIANG_BUS_TOKEN_FILE`` env var,
3. ``~/.khonliang/bus.token`` (next to ``bus.sock``).

The bus creates the file (mode ``0600``) with a random token on first start
and refuses to start if an existing file is a symlink or other non-regular
file, not owned by the bus user, readable by group/other, empty, or not one
printable-ASCII token. Only the final path component is checked for symlinks:
the parent directories must be trusted (writable only by the bus user or
root). Rotate by replacing the file and restarting the bus and every client
that holds the token.
"""

from __future__ import annotations

import hmac
import os
import re
import secrets
import stat
import tempfile
from pathlib import Path

TOKEN_FILE_ENV = "KHONLIANG_BUS_TOKEN_FILE"
TOKEN_ENV = "KHONLIANG_BUS_TOKEN"

# Visible ASCII, no whitespace: always a valid HTTP header value, so a bad
# token file can never surface in a header-validation error message.
_TOKEN_RE = re.compile(r"[\x21-\x7e]+")

try:
    DEFAULT_TOKEN_PATH: Path | None = Path.home() / ".khonliang" / "bus.token"
except (RuntimeError, OSError):  # pragma: no cover - no resolvable home
    DEFAULT_TOKEN_PATH = None


def resolve_token_path(explicit: str | None = None) -> Path | None:
    """The token file path per the order in the module docstring."""
    raw = explicit or os.environ.get(TOKEN_FILE_ENV, "").strip()
    if raw:
        return Path(raw).expanduser()
    return DEFAULT_TOKEN_PATH


def load_or_create_server_token(path: Path) -> str:
    """Return the bus token from ``path``, creating it on first start.

    Raises ``SystemExit`` when the file cannot serve as a secret (see module
    docstring): the bus fails closed instead of running with a token that
    other local users can read.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    if not os.path.lexists(path):
        _publish_new_token(path)
    try:
        # O_NONBLOCK: a FIFO planted at the path must not hang startup
        # before fstat rejects it.
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError as e:
        raise SystemExit(f"bus: cannot open token file {path}: {e}")
    with os.fdopen(fd, "rb") as f:
        st = os.fstat(f.fileno())
        if not stat.S_ISREG(st.st_mode):
            raise SystemExit(f"bus: token file {path} is not a regular file")
        if st.st_uid != os.geteuid():
            raise SystemExit(f"bus: token file {path} is not owned by the bus user")
        if st.st_mode & 0o077:
            raise SystemExit(
                f"bus: token file {path} is accessible by group/other "
                f"(mode {stat.S_IMODE(st.st_mode):o}); chmod 600 it"
            )
        try:
            token = f.read().decode("ascii").strip()
        except UnicodeDecodeError:
            raise SystemExit(f"bus: token file {path} must hold one printable-ASCII token") from None
    if not token:
        raise SystemExit(f"bus: token file {path} is empty")
    if not _TOKEN_RE.fullmatch(token):
        raise SystemExit(f"bus: token file {path} must hold one printable-ASCII token")
    return token


def _publish_new_token(path: Path) -> None:
    """Atomically create ``path`` holding a fresh token, never overwriting.

    The token is fully written to a private (``0600``) temp file first, then
    hard-linked into place, so a concurrent reader never sees a partial file;
    if another starter won the race its file is kept.
    """
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".bus.token.")
    try:
        with os.fdopen(fd, "w") as f:
            f.write(secrets.token_urlsafe(32) + "\n")
        try:
            os.link(tmp, path)
        except FileExistsError:
            pass
    finally:
        os.unlink(tmp)


def read_client_token(explicit: str | None = None) -> str | None:
    """The bus token for a client, or None when the default file is absent.

    A client without the token still works for every unauthenticated route;
    only the lifecycle routes reject it. An explicitly configured path
    (argument or env) that cannot be read or is empty raises ``OSError``:
    that is a misconfiguration, not an unprivileged client. A token that is
    not one printable-ASCII word raises ``ValueError`` (without echoing it).
    """
    configured = bool(explicit or os.environ.get(TOKEN_FILE_ENV, "").strip())
    if not configured and TOKEN_ENV in os.environ:
        token = os.environ[TOKEN_ENV].strip()
        if not _TOKEN_RE.fullmatch(token):
            raise ValueError(f"{TOKEN_ENV} must hold one printable-ASCII token")
        return token
    path = resolve_token_path(explicit)
    if path is None:
        return None
    try:
        token = path.read_bytes().decode("ascii").strip()
    except UnicodeDecodeError:
        raise ValueError(f"bus token file {path} must hold one printable-ASCII token") from None
    except OSError:
        if configured:
            raise
        return None
    if not token:
        if configured:
            raise OSError(f"bus token file {path} is empty")
        return None
    if not _TOKEN_RE.fullmatch(token):
        raise ValueError(f"bus token file {path} must hold one printable-ASCII token")
    return token


def is_client_token_configured(explicit: str | None = None) -> bool:
    """Whether credentials were chosen explicitly (argument or env)."""
    return bool(explicit or os.environ.get(TOKEN_FILE_ENV, "").strip() or TOKEN_ENV in os.environ)


def bearer_matches(authorization: str | None, token: str | None) -> bool:
    """Constant-time check of an ``Authorization: Bearer <token>`` header.

    An empty or missing expected token never matches.
    """
    if not token:
        return False
    scheme, _, supplied = (authorization or "").partition(" ")
    if scheme.lower() != "bearer":
        return False
    return hmac.compare_digest(supplied.strip().encode(), token.encode())
