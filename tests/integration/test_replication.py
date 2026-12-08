import asyncio

import httpx
import pytest

from nexuskv.cluster.membership import Membership
from nexuskv.cluster.worker import worker_app
from nexuskv.config import Settings
from nexuskv.core.shard import Shard
from nexuskv.core.store import CommandError
from nexuskv.persistence.journal import Journal
from nexuskv.security import Principal

USER = Principal("alice", frozenset({"default"}))


async def test_full_incremental_duplicate_and_gap(tmp_path, clock):
    settings = Settings()
    primary = Shard(clock, settings.policies, backlog_bytes=1024, budget=550)
    replica = Shard(clock, settings.policies, primary=False, journal=Journal(tmp_path, 1))
    primary.store.eviction = "lru"
    await primary.command([b"SET", b"a", b"1", b"PX", b"1000"], USER)
    await primary.command([b"RATE_LIMIT", b"alice", b"default", b"3", b"retry"], USER)
    await replica.receive(await primary.pull(0, True))
    assert replica.image() == primary.image()
    await primary.command([b"SET", b"b", b"x" * 200], USER)
    update = await primary.pull(replica.offset, False)
    assert "records" in update
    await replica.receive(update)
    await replica.receive(update)
    assert replica.image() == primary.image()
    assert b"a" not in replica.store.data
    with pytest.raises(CommandError, match="epoch"):
        await replica.receive(update | {"epoch": 9})
    with pytest.raises(CommandError, match="gap"):
        await replica.receive({"epoch": 1, "latest": 8, "records": [(8, primary.image())]})
    for i in range(12):
        await primary.command([b"SET", b"b", str(i).encode()], USER)
    image = await primary.pull(replica.offset, False)
    assert "image" in image
    await replica.receive(image)
    recreated = Shard(clock, settings.policies, primary=False, journal=Journal(tmp_path, 1))
    assert recreated.image() == primary.image()


async def test_replica_ack_waits_and_timeout_is_ambiguous(clock):
    primary = Shard(clock, {}, require_ack=True)
    pending = asyncio.create_task(primary.command([b"SET", b"k", b"v"], USER))
    async with asyncio.timeout(1):
        while primary.offset != 1:
            await asyncio.sleep(0)
    assert not pending.done()
    await primary.pull(0, False)
    assert not pending.done()
    await primary.pull(1, False)
    assert await pending == "OK"
    with pytest.raises(CommandError, match="ambiguous"):
        await primary.command([b"INCR", b"n"], USER, ack_timeout=0.01)
    assert await primary.command([b"GET", b"n"], USER) == b"1"


async def test_worker_rejects_stale_wrong_owner_and_missing_credentials(clock):
    settings = Settings()
    membership = Membership(
        {
            "version": 2,
            "shards": [
                {"shard": "s1", "primary": "p1", "replica": "r1", "epoch": 8},
                {"shard": "s2", "primary": "p2", "replica": "", "epoch": 8},
            ],
            "nodes": {"p1": "http://p1", "r1": "http://r1", "p2": "http://p2"},
        }
    )
    primary = Shard(clock, {}, epoch=8)
    app = worker_app(primary, membership, "p1", membership.members["s1"], settings, "secret")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (
            await client.post("/internal/status", json={"version": 2, "epoch": 8})
        ).status_code == 403
        client.headers["X-Nexus-Internal"] = "secret"
        response = await client.post("/internal/status", json={"version": 1, "epoch": 8})
        assert response.json()["error"]["code"] == "STALE"
        from nexuskv.core.shard import binary

        key = next(
            str(i).encode() for i in range(100) if membership.ring.route(str(i).encode()) == "s2"
        )
        response = await client.post(
            "/internal/command",
            json={
                "version": 2,
                "epoch": 8,
                "parts": [binary(b"GET"), binary(key)],
                "principal": {"identity": "alice", "policies": [], "admin": False},
            },
        )
        assert response.json()["error"]["code"] == "STALE"
