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
CLIENT_ORIGINS = ("mcp", "gateway", "operator")
CLIENT_VERIFIERS = ".client-digests.json"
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


def _publish_file(path: Path, data: bytes, *, mode: int, owner: tuple[int, int] | None = None,
                  replace: bool = False) -> None:
    fd, pending = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as f:
            if owner is not None:
                os.fchown(f.fileno(), *owner)
            os.fchmod(f.fileno(), mode)
            f.write(data)
        if replace:
            os.replace(pending, path)
        else:
            os.link(pending, path)
    finally:
        Path(pending).unlink(missing_ok=True)


def _load_or_create(path: Path, *, mode: int = 0o600, owner: tuple[int, int] | None = None) -> str:
    try:
        return read_token(path)
    except FileNotFoundError:
        pass
    token = secrets.token_urlsafe(32)
    try:
        _publish_file(path, token.encode("ascii") + b"\n", mode=mode, owner=owner)
    except FileExistsError:
        return read_token(path)
    return token


class OriginTokens:
    def __init__(self, directory: str | Path, *, toll_devices: dict[str, str] | None = None):
        directory = Path(directory)
        self._devices: dict[str, bytes] = {}
        if toll_devices is not None:
            if not isinstance(toll_devices, dict) or any(
                not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", name)
                or name in CLIENT_ORIGINS or not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest)
                for name, digest in toll_devices.items()
            ):
                raise ValueError("edge.toll_devices must map device names to SHA-256 hex verifiers")
            if len(set(toll_devices.values())) != len(toll_devices):
                raise ValueError("edge.toll_devices must use a distinct credential for each device")
            self._devices = {name: bytes.fromhex(digest) for name, digest in toll_devices.items()}
        self.agent_directory = directory / "agents"
        self._client_verifiers = directory / "clients" / CLIENT_VERIFIERS
        self._lock = threading.Lock()
        self._agent_digests: dict[str, bytes] = {}
        self._agents_by_digest: dict[bytes, str] = {}
        self._clients: dict[str, bytes] = {}

    def load(self, agent_ids: list[str]) -> None:
        with self._lock:
            try:
                self.agent_directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            except OSError:
                logger.warning("Cannot create bus agent origin token directory %s", self.agent_directory)
            self._agent_digests.clear()
            self._agents_by_digest.clear()
            self._clients.clear()
            try:
                data = json.loads(self._client_verifiers.read_text(encoding="ascii"))
                for origin in CLIENT_ORIGINS:
                    value = data.get(origin)
                    if isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value):
                        self._clients[origin] = bytes.fromhex(value)
            except FileNotFoundError:
                pass
            except (OSError, ValueError, AttributeError):
                logger.warning("Cannot load bus client origin verifiers")
            for agent_id in agent_ids:
                self._load_agent(agent_id)

    def _load_agent(self, agent_id: str) -> str | None:
        self._forget_agent(agent_id)
        try:
            token = _load_or_create(self.agent_directory / _agent_file(agent_id))
        except (OSError, ValueError):
            logger.warning("Cannot load bus agent origin credential %s", _agent_file(agent_id))
            return None
        digest = _digest(token)
        self._agent_digests[agent_id] = digest
        self._agents_by_digest[digest] = agent_id
        return token

    def agent_token(self, agent_id: str) -> str | None:
        with self._lock:
            return self._load_agent(agent_id)

    def rotate_agent(self, agent_id: str) -> None:
        # Only require writable storage when there is a credential to replace.
        # Keep the old mapping if rotation fails; the install must then fail.
        with self._lock:
            path = self.agent_directory / _agent_file(agent_id)
            if agent_id not in self._agent_digests:
                try:
                    path.lstat()
                except (FileNotFoundError, NotADirectoryError):
                    self._forget_agent(agent_id)
                    return
            self.agent_directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            token = secrets.token_urlsafe(32)
            _publish_file(path, token.encode("ascii") + b"\n", mode=0o600, replace=True)
            self._forget_agent(agent_id)
            digest = _digest(token)
            self._agent_digests[agent_id] = digest
            self._agents_by_digest[digest] = agent_id

    def _forget_agent(self, agent_id: str) -> None:
        digest = self._agent_digests.pop(agent_id, None)
        if digest is not None:
            self._agents_by_digest.pop(digest, None)

    def remove_agent(self, agent_id: str) -> None:
        with self._lock:
            self._forget_agent(agent_id)
            try:
                (self.agent_directory / _agent_file(agent_id)).unlink(missing_ok=True)
            except OSError:
                logger.warning("Cannot remove bus agent origin credential %s", _agent_file(agent_id))

    def has_agent(self, agent_id: str) -> bool:
        with self._lock:
            return agent_id in self._agent_digests

    def identify(self, authorization: str | None) -> tuple[str, str | None]:
        match = _BEARER.fullmatch(authorization) if authorization else None
        if match is None:
            return UNKNOWN_ORIGIN
        digest = _digest(match[1])
        with self._lock:
            agent = self._agents_by_digest.get(digest)
            for origin, expected in self._clients.items():
                if hmac.compare_digest(digest, expected):
                    return origin, origin
            if agent is not None:
                return "agent", agent
            for device, expected in self._devices.items():
                if hmac.compare_digest(digest, expected):
                    return "mcp", device
            return UNKNOWN_ORIGIN


def _set_access(path: Path, uid: int, gid: int, mode: int) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fchown(fd, uid, gid)
        os.fchmod(fd, mode)
    finally:
        os.close(fd)


def _provision(directory: Path, mcp_owner: str) -> None:
    bus_uid = pwd.getpwnam("khonliang").pw_uid
    bus_gid = grp.getgrnam("khonliang").gr_gid
    gateway_gid = grp.getgrnam("khonliang-gw").gr_gid
    mcp = pwd.getpwnam(mcp_owner)
    directory.mkdir(mode=0o755, parents=True, exist_ok=True)
    _set_access(directory, 0, 0, 0o755)
    agents = directory / "agents"
    agents.mkdir(mode=0o700, exist_ok=True)
    _set_access(agents, bus_uid, bus_gid, 0o700)
    clients = directory / "clients"
    clients.mkdir(mode=0o755, exist_ok=True)
    _set_access(clients, 0, 0, 0o755)
    verifiers = {}
    for origin, owner, mode in (
        ("mcp", (mcp.pw_uid, mcp.pw_gid), 0o400),
        ("gateway", (0, gateway_gid), 0o640),
        ("operator", (0, 0), 0o600),
    ):
        path = clients / f"{origin}.token"
        token = _load_or_create(path, mode=mode, owner=owner)
        _set_access(path, *owner, mode)
        verifiers[origin] = _digest(token).hex()
    _publish_file(
        clients / CLIENT_VERIFIERS, json.dumps(verifiers).encode("ascii"),
        mode=0o640, owner=(0, bus_gid), replace=True,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Provision bus origin credentials without displaying them")
    parser.add_argument("--directory", type=Path, default=DEFAULT_ORIGIN_TOKEN_DIR)
    parser.add_argument("--mcp-owner", required=True)
    args = parser.parse_args()
    if os.geteuid() != 0:
        parser.error("production provisioning must run as root")
    try:
        _provision(args.directory, args.mcp_owner)
    except (OSError, ValueError, KeyError):
        parser.exit(1, "Cannot provision bus origin credentials; check the directory, users and groups.\n")


if __name__ == "__main__":
    main()
