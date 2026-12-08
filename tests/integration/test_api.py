import base64

import httpx
import pytest

from nexuskv.api import api
from nexuskv.cluster.router import Router
from nexuskv.config import Settings
from nexuskv.core.shard import Shard
from nexuskv.security import Principal, Security

AUTH = {"Authorization": "Bearer client-token"}


@pytest.fixture
async def gateway(clock):
    config = Settings()
    shard = Shard(clock, config.policies)
    security = Security(
        ((b"client-token", Principal("alice", frozenset({"default"}))),), b"root-token"
    )
    app = api(Router(config, local=shard), security, snapshots=shard.snapshot)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield client, shard


async def test_http_protocol_and_auth(gateway):
    http, shard = gateway
    assert (await http.get("/health/live")).json() == {"live": True}
    assert (await http.get("/health/ready")).status_code == 200
    assert (await http.get("/v1/kv/k")).status_code == 401
    assert (await http.put("/v1/kv/k", headers=AUTH, json={"value_b64": "@!"})).status_code == 400
    value = base64.b64encode(b"\x00\xff").decode()
    assert (
        await http.put("/v1/kv/k", headers=AUTH, json={"value_b64": value, "ttl_ms": 1500})
    ).status_code == 200
    assert (await http.get("/v1/kv/k", headers=AUTH)).json() == {"value_b64": value}
    assert await shard.command([b"GET", b"k"], Principal("service")) == b"\x00\xff"
    assert (await http.delete("/v1/kv/k", headers=AUTH)).json() == {"deleted": 1}
    assert (await http.get("/v1/kv/k", headers=AUTH)).status_code == 404
    assert (await http.get("/openapi.json")).status_code == 200
    assert "nexuskv_request_duration_seconds_bucket" in (await http.get("/metrics")).text
    assert (await http.post("/v1/admin/snapshot", headers=AUTH)).status_code == 403
    admin = {"Authorization": "Bearer root-token"}
    assert (await http.post("/v1/admin/snapshot", headers=admin)).status_code == 200
    assert (await http.post("/v1/admin/snapshot", headers=admin)).status_code == 503
    assert (await http.put("/v1/kv/k", headers=AUTH, content=b"x" * (3 << 20))).status_code == 413


async def test_http_limit_headers_scoping_and_unavailability(gateway):
    http, shard = gateway
    data = {"identity": "alice", "policy": "default", "cost": 12, "request_id": "first"}
    first = await http.post("/v1/ratelimit/check", headers=AUTH, json=data)
    assert first.status_code == 200
    assert first.headers["ratelimit-remaining"] == "0"
    duplicate = await http.post("/v1/ratelimit/check", headers=AUTH, json=data)
    assert duplicate.json() == first.json()
    denied = await http.post(
        "/v1/ratelimit/check", headers=AUTH, json=data | {"request_id": "second"}
    )
    assert denied.status_code == 429 and int(denied.headers["retry-after"]) >= 1
    unauthorized = await http.post(
        "/v1/ratelimit/check", headers=AUTH, json=data | {"identity": "other"}
    )
    assert unauthorized.status_code == 403
    shard.rate_blocked = True
    assert (await http.post("/v1/ratelimit/check", headers=AUTH, json=data)).status_code == 503
