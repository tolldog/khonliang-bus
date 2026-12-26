"""Bus token: shared-secret auth for the agent lifecycle routes.

``POST /v1/install``, ``DELETE /v1/install/{id}`` and
``POST /v1/install/{id}/{start,stop,restart}`` set and run the command the bus
launches as its own user, so they require ``Authorization: Bearer <token>``
(bug_khonliang-bus_bd5d7d30). The token lives in a file readable only by the
bus's service user; callers that may manage agents (deploy tooling, operators
running ``python -m <agent> install``, an operator's MCP adapter) read the same
file. Anyone who cannot read it cannot install or (re)start agents.

Path resolution, shared by the bus and its clients:

1. an explicit path (``--token-file``),
2. ``KHONLIANG_BUS_TOKEN_FILE`` env var,
3. ``~/.khonliang/bus.token`` (next to ``bus.sock``).

The bus creates the file (mode ``0600``) with a random token on first start
and refuses to start if an existing file is a symlink, not owned by the bus
user, readable by group/other, or empty. Rotate by replacing the file and
restarting the bus.
"""

from __future__ import annotations

import hmac
import os
import secrets
import stat
from pathlib import Path

TOKEN_FILE_ENV = "KHONLIANG_BUS_TOKEN_FILE"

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
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    except FileExistsError:
        pass
    else:
        with os.fdopen(fd, "w") as f:
            f.write(secrets.token_urlsafe(32) + "\n")
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError as e:
        raise SystemExit(f"bus: cannot open token file {path}: {e}")
    with os.fdopen(fd) as f:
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
        token = f.read().strip()
    if not token:
        raise SystemExit(f"bus: token file {path} is empty")
    return token


def read_client_token(explicit: str | None = None) -> str | None:
    """The bus token for a client, or None when the default file is absent.

    A client without the token still works for every unauthenticated route;
    only the lifecycle routes reject it. An explicitly configured path
    (argument or env) that cannot be read raises ``OSError``: that is a
    misconfiguration, not an unprivileged client.
    """
    configured = explicit or os.environ.get(TOKEN_FILE_ENV, "").strip()
    path = resolve_token_path(explicit)
    if path is None:
        return None
    try:
        token = path.read_text().strip()
    except OSError:
        if configured:
            raise
        return None
    return token or None


def bearer_matches(authorization: str | None, token: str) -> bool:
    """Constant-time check of an ``Authorization: Bearer <token>`` header."""
    scheme, _, supplied = (authorization or "").partition(" ")
    if scheme.lower() != "bearer":
        return False
    return hmac.compare_digest(supplied.strip().encode(), token.encode())
