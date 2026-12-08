"""Bounded trusted HTTP RPC and single-authority routing."""

import asyncio
import json
import logging
import time
from collections import Counter
from typing import Any

import httpx

from nexuskv.config import Settings
from nexuskv.core.commands import ARITY, Reply, integer, validate
from nexuskv.core.shard import Shard, binary, unbinary
from nexuskv.core.store import CommandError
from nexuskv.security import Principal

from .membership import Membership

log = logging.getLogger(__name__)
MAX_RPC = 96 << 20
CURSOR_BASE = 1 << 48
BOUNDS = (0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5)


def wire(reply: Reply) -> Any:
    if isinstance(reply, bytes):
        return {"binary": binary(reply)}
    if isinstance(reply, list):
        return list(map(wire, reply))
    return reply


def unwire(value: Any) -> Reply:
    if isinstance(value, dict):
        return unbinary(value["binary"])
    if isinstance(value, list):
        return list(map(unwire, value))
    if value is None or type(value) in {int, str}:
        return value
    raise ValueError("invalid RPC response")


class RPC:
    def __init__(self, secret: str, max_inflight: int = 256) -> None:
        self.http = httpx.AsyncClient(
            headers={"X-Nexus-Internal": secret},
            timeout=httpx.Timeout(5.0, connect=1.0, pool=0.5),
            limits=httpx.Limits(max_connections=max_inflight, max_keepalive_connections=64),
            trust_env=False,
        )
        self.inflight = 0
        self.max_inflight = max_inflight

    async def close(self) -> None:
        await self.http.aclose()

    async def post(
        self,
        address: str,
        path: str,
        body: dict[str, Any],
        *,
        timeout: float = 5,
        limit: int = 6 << 20,
    ) -> dict[str, Any]:
        if self.inflight >= self.max_inflight:
            raise CommandError("router capacity exhausted", "BUSY")
        self.inflight += 1
        try:
            async with (
                asyncio.timeout(timeout),
                self.http.stream(
                    "POST",
                    address.rstrip("/") + path,
                    json=body,
                ) as response,
            ):
                response.raise_for_status()
                raw = bytearray()
                async for chunk in response.aiter_bytes():
                    raw.extend(chunk)
                    if len(raw) > limit:
                        raise ValueError("RPC frame exceeds limit")
            payload = json.loads(raw)
            if not isinstance(payload, dict):
                raise ValueError("invalid RPC response")
            if "error" in payload:
                raise CommandError(payload["error"]["message"], payload["error"]["code"])
            return payload
        except (httpx.HTTPError, TimeoutError, ValueError) as exc:
            log.debug("rpc_failed path=%s cause=%s", path, type(exc).__name__)
            raise CommandError(
                "node unavailable; write outcome may be ambiguous", "UNAVAILABLE"
            ) from exc
        finally:
            self.inflight -= 1


class Metrics:
    def __init__(self) -> None:
        self.commands: Counter[tuple[str, str]] = Counter()
        self.buckets = [0] * len(BOUNDS)
        self.count = 0
        self.sum = 0.0
        self.start = time.monotonic()

    def observe(self, parts: list[bytes], outcome: str, seconds: float) -> None:
        command = parts[0].upper() if parts and len(parts[0]) <= 32 else b""
        label = command.decode() if command in ARITY else "UNKNOWN"
        self.commands[(label, outcome)] += 1
        self.count += 1
        self.sum += seconds
        for index, bound in enumerate(BOUNDS):
            self.buckets[index] += int(seconds <= bound)


class Router:
    def __init__(
        self,
        settings: Settings,
        *,
        membership: Membership | None = None,
        rpc: RPC | None = None,
        local: Shard | None = None,
    ) -> None:
        self.settings = settings
        self.membership = membership
        self.rpc = rpc
        self.local = local
        self.metrics = Metrics()

    async def execute(self, parts: list[bytes], principal: Principal) -> Reply:
        start = time.perf_counter()
        outcome = "error"
        try:
            reply = await self.route(parts, principal)
            outcome = "ok"
            return reply
        finally:
            self.metrics.observe(parts, outcome, time.perf_counter() - start)

    async def remote(self, shard: str, parts: list[bytes], principal: Principal) -> Reply:
        assert self.membership and self.rpc
        member = self.membership.members[shard]
        payload = await self.rpc.post(
            self.membership.nodes[member.primary],
            "/internal/command",
            {
                "version": self.membership.version,
                "epoch": member.epoch,
                "parts": [binary(part) for part in parts],
                "principal": {
                    "identity": principal.identity,
                    "policies": sorted(principal.policies),
                    "admin": principal.admin,
                },
            },
        )
        return unwire(payload["reply"])

    async def route(self, parts: list[bytes], principal: Principal) -> Reply:
        cfg = self.settings
        command, _ = validate(parts, cfg.max_key, cfg.max_value)
        if self.local is not None:
            return await self.local.command(parts, principal)
        assert self.membership
        if command == b"PING":
            return parts[1] if len(parts) == 2 else "PONG"
        if command == b"SCAN":
            cursor = integer(parts[1])
            index, position = divmod(cursor, CURSOR_BASE)
            if cursor < 0 or index >= len(self.membership.order):
                raise CommandError("invalid cluster SCAN cursor")
            response = await self.remote(
                self.membership.order[index],
                [b"SCAN", str(position).encode(), *parts[2:]],
                principal,
            )
            assert isinstance(response, list) and isinstance(response[0], int)
            if response[0]:
                response[0] += index * CURSOR_BASE
            elif index + 1 < len(self.membership.order):
                response[0] = (index + 1) * CURSOR_BASE
            return response
        if command in {b"INFO", b"DBSIZE"}:
            replies = await asyncio.gather(
                *(self.remote(shard, parts, principal) for shard in self.membership.order)
            )
            if command == b"DBSIZE":
                return sum(reply for reply in replies if isinstance(reply, int))
            return b"".join(
                f"# {shard}\n".encode() + reply
                for shard, reply in zip(self.membership.order, replies, strict=True)
                if isinstance(reply, bytes)
            )
        owner = self.membership.owner(parts, principal, cfg.max_key, cfg.max_value)
        return await self.remote(owner, parts, principal)

    async def status(self) -> dict[str, Any]:
        if self.local is not None:
            return {
                "version": 1,
                "ready": not self.local.fault,
                "nodes": [
                    {"node": "local", "shard": "local", **self.local.status()},
                ],
            }
        assert self.membership and self.rpc
        cluster = self.membership
        rpc = self.rpc

        async def status(node: str) -> dict[str, Any]:
            member = cluster.member_for(node)
            info = {"node": node, "shard": member.shard, "primary": node == member.primary}
            try:
                payload = await rpc.post(
                    cluster.nodes[node],
                    "/internal/status",
                    {"version": cluster.version, "epoch": member.epoch},
                    timeout=1,
                )
                return info | payload
            except CommandError:
                return info | {"available": False}

        nodes = await asyncio.gather(*(status(node) for node in sorted(cluster.nodes)))
        return {
            "version": cluster.version,
            "ready": all(node["available"] for node in nodes if node["primary"]),
            "nodes": nodes,
        }
