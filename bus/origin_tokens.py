"""Per-principal bus credentials and privileged token provisioning."""
from __future__ import annotations

import argparse
import grp
import hashlib
import hmac
import json
import logging
import os
import pwd
import re
import secrets
import tempfile
import threading
from pathlib import Path
from urllib.parse import quote

DEFAULT_ORIGIN_TOKEN_DIR = Path("/opt/khonliang/etc/bus/origin-tokens")
SERVICE_ORIGINS = ("mcp", "gateway", "operator")
RESTRICTED_FILE = ".restricted-digests.json"
RESTRICTED_ORIGINS = ("gateway", "operator")
UNKNOWN_ORIGIN = ("unknown", None)
TRUSTED_ORIGINS = frozenset({"agent", "operator"})
_BEARER = re.compile(r"Bearer +([A-Za-z0-9._~+/-]+=*)", re.IGNORECASE | re.ASCII)
_TOKEN = re.compile(r"[A-Za-z0-9._~+/-]+=*")
logger = logging.getLogger(__name__)


def _agent_file(agent_id: str) -> str:
    # Percent-encode separators and '%' so distinct IDs never share credentials.
    return f"agent-{quote(agent_id, safe='')}.token"


def _digest(token: str) -> bytes:
    return hashlib.sha256(token.encode("ascii")).digest()


def read_token(path: Path) -> str:
    token = path.read_text(encoding="ascii").strip()
    if not _TOKEN.fullmatch(token):
        raise ValueError("invalid token file format")
    return token


def _load_or_create(path: Path) -> str:
    try:
        return read_token(path)
    except FileNotFoundError:
        pass
    token = secrets.token_urlsafe(32)
    # Publish a complete, mode-0640 file without ever replacing another
    # process's credential (the bus and the provisioning CLI can overlap).
    with tempfile.NamedTemporaryFile(dir=path.parent) as pending:
        os.fchmod(pending.fileno(), 0o640)
        pending.write(f"{token}\n".encode("ascii"))
        pending.flush()
        try:
            os.link(pending.name, path)
        except FileExistsError:
            return read_token(path)
    return token


class OriginTokens:
    def __init__(self, directory: str | Path):
        self.directory = Path(directory)
        self._lock = threading.Lock()
        self._agent_digests: dict[str, bytes] = {}
        self._credentials: dict[bytes, tuple[str, str]] = {}
        self._restricted: dict[str, bytes] = {}

    def load(self, agent_ids: list[str]) -> None:
        with self._lock:
            try:
                self.directory.mkdir(mode=0o750, parents=True, exist_ok=True)
            except OSError:
                logger.warning("Cannot create bus origin token directory %s", self.directory)
            self._credentials.clear()
            self._agent_digests.clear()
            self._restricted.clear()
            try:
                data = json.loads((self.directory / RESTRICTED_FILE).read_text(encoding="ascii"))
                for origin in RESTRICTED_ORIGINS:
                    value = data.get(origin)
                    if isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value):
                        self._restricted[origin] = bytes.fromhex(value)
            except FileNotFoundError:
                pass
            except (OSError, ValueError, AttributeError):
                logger.warning("Cannot load restricted bus origin verifiers")
            for origin in SERVICE_ORIGINS:
                if origin in self._restricted:
                    continue
                token = self._load_token(f"{origin}.token")
                if token is not None:
                    if origin in RESTRICTED_ORIGINS:
                        self._restricted[origin] = _digest(token)
                    else:
                        self._credentials[_digest(token)] = (origin, origin)
            for agent_id in agent_ids:
                self._load_agent(agent_id)

    def _load_token(self, filename: str) -> str | None:
        try:
            return _load_or_create(self.directory / filename)
        except (OSError, ValueError):
            logger.warning("Cannot load bus origin credential %s", filename)
            return None

    def _load_agent(self, agent_id: str) -> str | None:
        self._forget_agent(agent_id)
        token = self._load_token(_agent_file(agent_id))
        if token is not None:
            digest = _digest(token)
            self._agent_digests[agent_id] = digest
            self._credentials[digest] = ("agent", agent_id)
        return token

    def agent_token(self, agent_id: str) -> str | None:
        with self._lock:
            # Retry unavailable files and pick up replacements at spawn,
            # including after privileged provisioning in a root-owned directory.
            return self._load_agent(agent_id)

    def _forget_agent(self, agent_id: str) -> None:
        digest = self._agent_digests.pop(agent_id, None)
        if digest is not None:
            self._credentials.pop(digest, None)

    def remove_agent(self, agent_id: str) -> None:
        with self._lock:
            self._forget_agent(agent_id)

    def identify(self, authorization: str | None) -> tuple[str, str | None]:
        match = _BEARER.fullmatch(authorization) if authorization else None
        if match is None:
            return UNKNOWN_ORIGIN
        digest = _digest(match[1])
        with self._lock:
            identity = self._credentials.get(digest)
            for origin, expected in self._restricted.items():
                if hmac.compare_digest(digest, expected):
                    return origin, origin
            return identity or UNKNOWN_ORIGIN


def _set_access(path: Path, uid: int, gid: int, mode: int) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fchown(fd, uid, gid)
        os.fchmod(fd, mode)
    finally:
        os.close(fd)


def _provision(directory: Path, mcp_owner: str, agent_ids: list[str]) -> None:
    bus_gid = grp.getgrnam("khonliang").gr_gid
    gateway_gid = grp.getgrnam("khonliang-gw").gr_gid
    mcp_uid = pwd.getpwnam(mcp_owner).pw_uid
    directory.mkdir(mode=0o750, parents=True, exist_ok=True)
    _set_access(directory, 0, bus_gid, 0o750)
    restricted = {}
    for origin, uid, gid, mode in (
        ("mcp", mcp_uid, bus_gid, 0o440),
        ("gateway", 0, gateway_gid, 0o640),
        ("operator", 0, 0, 0o600),
    ):
        path = directory / f"{origin}.token"
        token = _load_or_create(path)
        _set_access(path, uid, gid, mode)
        if origin in RESTRICTED_ORIGINS:
            restricted[origin] = _digest(token).hex()
    for agent_id in agent_ids:
        path = directory / _agent_file(agent_id)
        _load_or_create(path)
        _set_access(path, 0, bus_gid, 0o640)
    fd, pending = tempfile.mkstemp(dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="ascii") as f:
            os.fchown(f.fileno(), 0, bus_gid)
            os.fchmod(f.fileno(), 0o640)
            json.dump(restricted, f)
        os.replace(pending, directory / RESTRICTED_FILE)
    finally:
        Path(pending).unlink(missing_ok=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Provision bus origin credentials without displaying them")
    parser.add_argument("--directory", type=Path, default=DEFAULT_ORIGIN_TOKEN_DIR)
    parser.add_argument("--mcp-owner", required=True)
    parser.add_argument("agent_ids", nargs="*")
    args = parser.parse_args()
    if os.geteuid() != 0:
        parser.error("production provisioning must run as root")
    try:
        _provision(args.directory, args.mcp_owner, args.agent_ids)
    except (OSError, ValueError, KeyError):
        parser.exit(1, "Cannot provision bus origin credentials; check the directory, users and groups.\n")


if __name__ == "__main__":
    main()
