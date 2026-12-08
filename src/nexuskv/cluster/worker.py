"""Authenticated worker RPC and a replica's ordered pull loop."""

import asyncio
import hmac
import logging
import time
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, StrictBool, StrictInt

from nexuskv.config import Settings
from nexuskv.core.commands import validate
from nexuskv.core.shard import Shard, unbinary
from nexuskv.core.store import CommandError
from nexuskv.security import Principal

from .membership import Member, Membership
from .router import MAX_RPC, RPC, wire

log = logging.getLogger(__name__)


class Versioned(BaseModel):
    version: StrictInt
    epoch: StrictInt


class PrincipalBody(BaseModel):
    identity: str = Field(min_length=1, max_length=64)
    policies: list[str] = Field(max_length=128)
    admin: StrictBool


class CommandBody(Versioned):
    parts: list[str] = Field(min_length=1, max_length=128)
    principal: PrincipalBody


class PullBody(Versioned):
    node: str = Field(min_length=1, max_length=64)
    offset: StrictInt
    fresh: StrictBool


def worker_app(
    shard: Shard,
    cluster: Membership,
    node: str,
    member: Member,
    settings: Settings,
    secret: str,
) -> FastAPI:
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

    @app.exception_handler(CommandError)
    async def worker_error(_req: Request, exc: CommandError) -> JSONResponse:
        return JSONResponse({"error": {"message": str(exc), "code": exc.code}})

    @app.middleware("http")
    async def authenticate(request: Request, call_next: Any) -> Any:
        if request.url.path.startswith("/internal/"):
            supplied = request.headers.get("x-nexus-internal", "").encode()
            if not secret or not hmac.compare_digest(supplied, secret.encode()):
                return JSONResponse({"error": {"code": "NOPERM"}}, status_code=403)
        return await call_next(request)

    def current(body: Versioned) -> None:
        if cluster.version != body.version or member.epoch != body.epoch:
            raise CommandError("stale routing version or primary epoch", "STALE")

    @app.get("/health/live")
    async def live() -> dict[str, bool]:
        return {"live": True}

    @app.post("/internal/command")
    async def command(body: CommandBody) -> dict[str, Any]:
        current(body)
        if not shard.primary or member.primary != node:
            raise CommandError("command addressed to a non-primary", "STALE")
        try:
            parts = list(map(unbinary, body.parts))
        except ValueError as exc:
            raise CommandError("invalid binary encoding") from exc
        if sum(map(len, parts)) > 2 << 20:
            raise CommandError("command exceeds frame budget", "LIMIT")
        p = body.principal
        principal = Principal(p.identity, frozenset(p.policies), p.admin)
        cmd, _ = validate(parts, settings.max_key, settings.max_value)
        if cmd not in {b"INFO", b"DBSIZE", b"SCAN", b"PING"}:
            owner = cluster.owner(parts, principal, settings.max_key, settings.max_value)
            if owner != member.shard:
                raise CommandError("command addressed to wrong owner", "STALE")
        reply = await shard.command(parts, principal)
        from nexuskv.protocol.resp import response_size

        if response_size(reply) > 2 << 20:
            raise CommandError("response exceeds frame budget", "LIMIT")
        return {"reply": wire(reply)}

    @app.post("/internal/pull")
    async def pull(body: PullBody) -> dict[str, Any]:
        current(body)
        if body.node != member.replica or not member.replica:
            raise CommandError("replica is outside membership", "NOPERM")
        return await shard.pull(body.offset, body.fresh)

    @app.post("/internal/status")
    async def status(body: Versioned) -> dict[str, Any]:
        current(body)
        return shard.status()

    @app.post("/internal/snapshot")
    async def snapshot(body: Versioned) -> dict[str, bool]:
        current(body)
        await shard.snapshot()
        return {"saved": True}

    return app


async def follow(shard: Shard, cluster: Membership, member: Member, rpc: RPC) -> None:
    fresh = True
    connected = False
    while True:
        try:
            update = await rpc.post(
                cluster.nodes[member.primary],
                "/internal/pull",
                {
                    "version": cluster.version,
                    "epoch": member.epoch,
                    "node": member.replica,
                    "offset": 0 if fresh else shard.offset,
                    "fresh": fresh,
                },
                timeout=5,
                limit=MAX_RPC,
            )
            await shard.receive(update)
            fresh = False
            connected = True
            await asyncio.sleep(0.1)
        except CommandError as exc:
            if exc.code == "RESYNC":
                fresh = True
            if connected:
                log.warning("replication_interrupted shard=%s code=%s", member.shard, exc.code)
                connected = False
            await asyncio.sleep(0.5)


async def maintenance(shard: Shard, seconds: int) -> None:
    last = time.monotonic()
    while True:
        await asyncio.sleep(0.2)
        try:
            await shard.upkeep()
            if seconds and time.monotonic() - last >= seconds:
                await shard.snapshot()
                last = time.monotonic()
        except CommandError:
            await asyncio.sleep(2)
