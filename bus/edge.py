"""Bus edge policies. Unlisted HTTP methods require an origin bearer."""
from __future__ import annotations

import logging
import time
from threading import Lock

from starlette.datastructures import Headers
from starlette.responses import JSONResponse
from starlette.routing import Match

from bus.auth import bearer_matches

logger = logging.getLogger(__name__)

# Keys are router templates (not user-supplied paths). A public endpoint must
# be an exact method/template match; no credentials are sourced from proxies.
PUBLIC_HTTP = frozenset({("GET", "/")})
HTTP_POLICIES = {
    ("GET", "/v1/install"): "readiness",
    ("POST", "/v1/install"): "lifecycle",
    ("DELETE", "/v1/install/{agent_id}"): "lifecycle",
    **{("POST", f"/v1/install/{{agent_id}}/{action}"): "control"
       for action in ("start", "stop", "restart")},
    ("POST", "/v1/webhooks/github"): "signature",
    **{("POST", f"/v1/webhooks/manage/{action}"): "admin"
       for action in ("install", "install_fleet", "audit", "audit_fleet", "repair")},
    ("GET", "/v1/webhooks/manage/check_funnel"): "admin",
}
WS_FRAMES = {
    "/v1/agent": frozenset({"register", "heartbeat", "response", "error", "publish",
                            "gap", "feedback", "deregister", "save_learning"}),
    "/v1/subscribe": frozenset({"subscribe", "ack"}),
}


class EdgePolicy:
    def __init__(self, mode: str):
        if mode not in ("warn", "enforce"):
            raise ValueError("edge.routes.mode must be warn or enforce")
        self.mode = mode
        self._next_log: dict[tuple[str, str], float] = {}
        self._log_lock = Lock()

    def permits(self, allowed: bool, route: str, kind: str) -> bool:
        if allowed:
            return True
        key = route, kind
        now = time.monotonic()
        with self._log_lock:
            emit = now >= self._next_log.get(key, 0.0)
            if emit:
                self._next_log[key] = now + 60
        if emit:
            logger.warning("edge_route_denial mode=%s route=%s principal_kind=%s", self.mode, route, kind)
        return self.mode == "warn"

    def frame(self, path: str, frame: object, kind: str, authenticated: bool) -> bool:
        name = frame if isinstance(frame, str) and frame in WS_FRAMES[path] else None
        return self.permits(authenticated and name is not None, f"WS {path}:{name or '<unknown>'}", kind)


class RouteGate:
    def __init__(self, app, *, routes, policy, identify, bus_token, control_token):
        self.app = app
        self.routes = routes
        self.policy = policy
        self.identify = identify
        self.bus_token = bus_token
        self.control_token = control_token

    async def __call__(self, scope, receive, send):
        if scope["type"] == "websocket" and scope["path"] not in WS_FRAMES:
            kind, _ = self.identify(Headers(scope=scope).get("authorization"))
            if not self.policy.permits(False, "WS <unmatched>", kind):
                await send({"type": "websocket.close", "code": 1008})
                return
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        template = "<unmatched>"
        method = scope["method"]
        for route in self.routes:
            match, _ = route.matches(scope)
            if match is Match.FULL:
                template = getattr(route, "path", "<unmatched>")
                break
        key = method, template
        policy = HTTP_POLICIES.get(key)
        if key not in PUBLIC_HTTP and policy not in ("lifecycle", "control", "signature"):
            auth = Headers(scope=scope).get("authorization")
            kind, principal = self.identify(auth)
            allowed = principal is not None
            if bearer_matches(auth, self.bus_token):
                kind = "admin"
            elif bearer_matches(auth, self.control_token):
                kind = "control"
            if policy == "admin":
                allowed = kind in {"admin", "operator"}
            elif policy == "readiness":
                allowed = allowed or kind == "admin"
            if not self.policy.permits(allowed, f"{method if template != '<unmatched>' else 'HTTP'} {template}", kind):
                response = JSONResponse({"detail": "required credential missing or invalid"}, status_code=401,
                                        headers={"WWW-Authenticate": "Bearer"})
                await response(scope, receive, send)
                return
        await self.app(scope, receive, send)
