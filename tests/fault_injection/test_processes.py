"""Real localhost cluster. Only subprocesses spawned by this fixture are signaled."""

import asyncio
import json
import os
import socket
import sys
from collections.abc import Awaitable, Callable

import httpx
import pytest

from nexuskv.client import Client, ConnectionFailure
from nexuskv.cluster.membership import Membership
from nexuskv.protocol.resp import RemoteError


def ports(count: int) -> list[int]:
    sockets = [socket.socket() for _ in range(count)]
    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


async def eventually(condition: Callable[[], Awaitable[bool]], timeout: float = 8) -> None:
    async with asyncio.timeout(timeout):
        while not await condition():
            await asyncio.sleep(0.03)


async def test_primary_and_replica_process_failures(tmp_path):
    first, second, follower, gateway, tcp = ports(5)
    content = {
        "version": 1,
        "nodes": {
            "p1": f"http://127.0.0.1:{first}",
            "p2": f"http://127.0.0.1:{second}",
            "r1": f"http://127.0.0.1:{follower}",
        },
        "shards": [
            {"shard": "s1", "primary": "p1", "replica": "r1"},
            {"shard": "s2", "primary": "p2", "replica": ""},
        ],
    }
    cfg = Membership(content)
    seed = tmp_path / "seed.json"
    seed.write_text(json.dumps(content))
    processes = set()
    root = tmp_path / "data"
    env = os.environ | {
        "NEXUS_REQUIRE_AUTH": "0",
        "NEXUS_FSYNC": "always",
        "NEXUS_REPLICA_ACK": "0",
    }

    async def start(node: str, http: int):
        args = (
            ["gateway", "--tcp-port", str(tcp)] if node == "gateway" else ["worker", "--node", node]
        )
        with (tmp_path / f"{node}.log").open("ab") as log:
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "nexuskv.main",
                "--state",
                str(root),
                *args,
                "--membership",
                str(seed),
                "--http-port",
                str(http),
                env=env,
                stdout=log,
                stderr=log,
            )
        processes.add(process)
        return process

    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{gateway}", trust_env=False) as http:

        async def replica_ready() -> bool:
            try:
                result = (await http.get("/v1/cluster/nodes")).raise_for_status().json()
            except (httpx.HTTPError, ValueError):
                return False
            return all(node["available"] for node in result["nodes"]) and any(
                node["node"] == "r1"
                and node.get("heartbeat_age_seconds") is not None
                and node["offset"] >= replica_offset
                for node in result["nodes"]
            )

        replica_offset = 0
        try:
            replica = await start("r1", follower)
            primary = await start("p1", first)
            await start("p2", second)
            await start("gateway", gateway)
            await eventually(replica_ready)
            key1 = next(
                str(i).encode() for i in range(100) if cfg.ring.route(str(i).encode()) == "s1"
            )
            key2 = next(
                str(i).encode() for i in range(100) if cfg.ring.route(str(i).encode()) == "s2"
            )
            async with Client(port=tcp) as client:
                assert await client.execute("SET", key1, b"v") == "OK"
                with pytest.raises(RemoteError) as error:
                    await client.execute("MGET", key1, key2)
                assert error.value.code == "CROSSSHARD"
                replica_offset = 1
                await eventually(replica_ready)
                replica.kill()
                await replica.wait()
                assert await client.execute("SET", key1, b"updated") == "OK"
                primary.kill()
                await primary.wait()
                with pytest.raises(RemoteError) as error:
                    await client.execute("GET", key1)
                assert error.value.code == "UNAVAILABLE"
                assert await client.execute("SET", key2, "healthy") == "OK"
                assert (await http.get("/health/ready")).status_code == 503
                await start("p1", first)
                await start("r1", follower)
                replica_offset = 2
                await eventually(replica_ready)
                assert await client.execute("GET", key1) == b"updated"
                assert await client.execute("GET", key2) == b"healthy"
                cursor = 0
                seen = set()
                while True:
                    cursor, page = await client.execute("SCAN", cursor, 2)
                    seen.update(page)
                    if cursor == 0:
                        break
                assert seen == {key1, key2}
        finally:
            for process in processes:
                if process.returncode is None:
                    process.terminate()
            await asyncio.gather(*(process.wait() for process in processes))


async def test_sdk_distinguishes_no_connection_from_sent_operation():
    from nexuskv.client import AmbiguousOutcome

    async def drop(reader, writer):
        await reader.read(64)
        writer.close()
        await writer.wait_closed()

    listener = await asyncio.start_server(drop, "127.0.0.1", 0)
    port = listener.sockets[0].getsockname()[1]
    try:
        with pytest.raises(AmbiguousOutcome):
            await Client(port=port, timeout=1).execute("INCR", "key")
    finally:
        listener.close()
        await listener.wait_closed()
    with pytest.raises(ConnectionFailure):
        await Client(port=port, timeout=1).execute("INCR", "key")
