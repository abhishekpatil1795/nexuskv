"""Public FastAPI gateway. All data operations go through the RESP command router."""

import asyncio
import json
import math
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Annotated, Any

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field, StrictInt
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from .cluster.router import BOUNDS, Router
from .core.commands import Reply
from .core.shard import binary, unbinary
from .core.store import CommandError
from .security import Principal, Security


class BoundedBody:
    """Read bounded HTTP bodies before framework JSON parsing."""

    def __init__(self, app: ASGIApp, limit: int, seconds: float = 5) -> None:
        self.app, self.limit, self.seconds = app, limit, seconds

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["method"] not in {"POST", "PUT", "PATCH", "DELETE"}:
            await self.app(scope, receive, send)
            return
        body = bytearray()
        try:
            async with asyncio.timeout(self.seconds):
                while True:
                    message = await receive()
                    if message["type"] == "http.disconnect":
                        return
                    chunk = message.get("body", b"")
                    if len(chunk) + len(body) > self.limit:
                        response = problem(413, "LIMIT", "request exceeds frame budget")
                        await response(scope, receive, send)
                        return
                    body.extend(chunk)
                    if not message.get("more_body"):
                        break
        except TimeoutError:
            await problem(408, "TIMEOUT", "request body timed out")(scope, receive, send)
            return
        delivered = False

        async def replay() -> Message:
            nonlocal delivered
            if delivered:
                return await receive()
            delivered = True
            return {"type": "http.request", "body": bytes(body)}

        await self.app(scope, replay, send)


class PutBody(BaseModel):
    value_b64: str = Field(max_length=1_398_104)
    ttl_ms: StrictInt | None = Field(default=None, ge=1, le=2**62 - 1)


class LimitBody(BaseModel):
    identity: str = Field(min_length=1, max_length=64)
    policy: str = Field(min_length=1, max_length=64)
    cost: StrictInt = Field(default=1, ge=1, le=10_000)
    request_id: str | None = Field(default=None, min_length=1, max_length=64)


def problem(status: int, code: str, message: str) -> JSONResponse:
    headers = {"WWW-Authenticate": "Bearer"} if status == 401 else None
    return JSONResponse({"error": {"code": code, "message": message}}, status, headers=headers)


def api(
    router: Router,
    security: Security,
    *,
    snapshots: Callable[[], Awaitable[None]],
    connections: Callable[[], int] = lambda: 0,
    migration_stats: Path | None = None,
) -> FastAPI:
    app = FastAPI(title="NexusKV", version="0.1.0")
    app.add_middleware(BoundedBody, limit=2 << 20)

    bearer = HTTPBearer(auto_error=False)

    def principal(
        request: Request,
        credential: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
    ) -> Principal:
        if credential is None:
            initial = security.initial()
            if initial is not None and "authorization" not in request.headers:
                return initial
            raise CommandError("bearer authentication required", "NOAUTH")
        token = credential.credentials.encode()
        if not 1 <= len(token) <= 512:
            raise CommandError("invalid bearer credential", "NOAUTH")
        return security.authenticate(token)

    identity = Depends(principal)

    @app.exception_handler(CommandError)
    async def command_error(_request: Request, exc: CommandError) -> JSONResponse:
        status = {
            "NOAUTH": 401,
            "NOPERM": 403,
            "MISSING": 404,
            "CROSSSHARD": 409,
            "STALE": 503,
            "UNAVAILABLE": 503,
            "OOM": 503,
            "BUSY": 503,
            "LIMIT": 413,
        }.get(exc.code, 400)
        return problem(status, exc.code, str(exc))

    @app.exception_handler(RequestValidationError)
    async def invalid(_request: Request, _exc: RequestValidationError) -> JSONResponse:
        return problem(422, "VALIDATION", "request validation failed")

    @app.exception_handler(HTTPException)
    async def http_error(_request: Request, exc: HTTPException) -> JSONResponse:
        return problem(exc.status_code, "HTTP", str(exc.detail))

    async def run(parts: list[bytes], user: Principal) -> Reply:
        try:
            return await asyncio.wait_for(router.execute(parts, user), 6)
        except TimeoutError as exc:
            raise CommandError(
                "operation timed out; outcome may be ambiguous", "UNAVAILABLE"
            ) from exc

    @app.get("/health/live")
    async def live() -> dict[str, bool]:
        return {"live": True}

    @app.get("/health/ready")
    async def ready() -> JSONResponse:
        report = await router.status()
        return JSONResponse({"ready": report["ready"]}, 200 if report["ready"] else 503)

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    async def dashboard() -> HTMLResponse:
        return HTMLResponse(
            Path(__file__).with_name("dashboard.html").read_text(),
            headers={"Cache-Control": "no-cache", "X-Content-Type-Options": "nosniff"},
        )

    @app.get("/v1/kv/{key:path}")
    async def get(key: str, user: Principal = identity) -> dict[str, str]:
        value = await run([b"GET", key.encode()], user)
        if value is None:
            raise CommandError("key not found", "MISSING")
        assert isinstance(value, bytes)
        return {"value_b64": binary(value)}

    @app.put("/v1/kv/{key:path}")
    async def put(key: str, body: PutBody, user: Principal = identity) -> dict[str, bool]:
        try:
            value = unbinary(body.value_b64)
        except ValueError as exc:
            raise CommandError("invalid standard base64 value") from exc
        parts = [b"SET", key.encode(), value]
        if body.ttl_ms is not None:
            parts.extend([b"PX", str(body.ttl_ms).encode()])
        await run(parts, user)
        return {"stored": True}

    @app.delete("/v1/kv/{key:path}")
    async def delete(key: str, user: Principal = identity) -> dict[str, Any]:
        return {"deleted": await run([b"DEL", key.encode()], user)}

    @app.post("/v1/ratelimit/check")
    async def quota(body: LimitBody, user: Principal = identity) -> JSONResponse:
        parts = [
            b"RATE_LIMIT",
            body.identity.encode(),
            body.policy.encode(),
            str(body.cost).encode(),
        ]
        if body.request_id is not None:
            parts.append(body.request_id.encode())
        result = await run(parts, user)
        assert isinstance(result, list)
        okay, remaining, retry, reset, policy, algorithm = result
        assert isinstance(retry, int) and isinstance(reset, int)
        limit = router.settings.policies[body.policy].capacity
        headers = {
            "RateLimit-Limit": str(limit),
            "RateLimit-Remaining": str(remaining),
            "RateLimit-Reset": str(math.ceil(reset / 1000)),
            "Cache-Control": "no-store",
        }
        if not okay:
            headers["Retry-After"] = str(max(1, math.ceil(retry / 1000)))
        return JSONResponse(
            {
                "allowed": bool(okay),
                "remaining": remaining,
                "retry_after_ms": retry,
                "reset_after_ms": reset,
                "policy": policy,
                "algorithm": algorithm,
            },
            status_code=200 if okay else 429,
            headers=headers,
        )

    @app.get("/v1/cluster/status")
    async def status(_user: Principal = identity) -> dict[str, Any]:
        return await router.status()

    @app.get("/v1/cluster/nodes")
    async def nodes(_user: Principal = identity) -> dict[str, Any]:
        return {"nodes": (await router.status())["nodes"]}

    def summary() -> dict[str, Any]:
        metrics = router.metrics
        return {
            "requests": metrics.count,
            "errors": sum(
                count for (_, outcome), count in metrics.commands.items() if outcome == "error"
            ),
            "mean_ms": metrics.sum * 1000 / metrics.count if metrics.count else 0.0,
            "connections": connections(),
            "uptime_seconds": time.monotonic() - metrics.start,
            "latency_buckets": [
                {"upper_ms": bound * 1000, "count": count}
                for bound, count in zip(BOUNDS, metrics.buckets, strict=True)
            ],
        }

    @app.get("/v1/stats")
    async def stats(_user: Principal = identity) -> dict[str, Any]:
        return summary() | await router.status()

    @app.post("/v1/admin/snapshot")
    async def snapshot(user: Principal = identity) -> dict[str, bool]:
        security.admin_check(user)
        await snapshots()
        return {"saved": True}

    @app.get("/metrics")
    async def prometheus() -> Response:
        metrics = router.metrics
        report = await router.status()
        rows = ["# TYPE nexuskv_command_total counter"]
        for (command, outcome), count in sorted(metrics.commands.items()):
            rows.append(f'nexuskv_command_total{{command="{command}",outcome="{outcome}"}} {count}')
        rows.append("# TYPE nexuskv_request_duration_seconds histogram")
        for bound, count in zip(BOUNDS, metrics.buckets, strict=True):
            rows.append(f'nexuskv_request_duration_seconds_bucket{{le="{bound}"}} {count}')
        rows.extend(
            [
                f'nexuskv_request_duration_seconds_bucket{{le="+Inf"}} {metrics.count}',
                f"nexuskv_request_duration_seconds_sum {metrics.sum}",
                f"nexuskv_request_duration_seconds_count {metrics.count}",
                f"nexuskv_active_connections {connections()}",
            ]
        )
        labels = (
            "available",
            "keys",
            "cache_bytes",
            "rate_bytes",
            "hits",
            "misses",
            "expired",
            "evicted",
            "offset",
            "ack_offset",
            "replication_lag",
            "rate_allowed",
            "rate_rejected",
            "rate_unavailable",
            "persistence_failures",
            "snapshot_seconds",
            "recovery_seconds",
            "heartbeat_age_seconds",
        )
        for node in report["nodes"]:
            for key in labels:
                value = node.get(key)
                if isinstance(value, bool):
                    value = int(value)
                if isinstance(value, int | float):
                    role = "primary" if node["primary"] else "replica"
                    tags = f'node="{node["node"]}",shard="{node["shard"]}",role="{role}"'
                    rows.append(f"nexuskv_{key}{{{tags}}} {value}")
        if migration_stats and migration_stats.is_file():
            try:
                stats = json.loads(await asyncio.to_thread(migration_stats.read_text))
                rows.append(f"nexuskv_rebalance_seconds {float(stats['seconds'])}")
                rows.append(f"nexuskv_rebalance_keys_moved {int(stats['moved'])}")
            except (ValueError, OSError, KeyError):
                rows.append("nexuskv_rebalance_stats_error 1")
        return PlainTextResponse("\n".join(rows) + "\n", media_type="text/plain; version=0.0.4")

    return app
