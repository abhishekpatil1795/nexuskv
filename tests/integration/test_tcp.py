import asyncio

import pytest

from nexuskv.core.clock import SystemClock
from nexuskv.core.commands import execute, validate
from nexuskv.core.store import Store
from nexuskv.protocol.resp import Reader, RemoteError, encode
from nexuskv.security import Security
from nexuskv.tcp import TCPServer


@pytest.fixture
async def server():
    store = Store(SystemClock())

    async def handler(parts, _principal):
        command, _ = validate(parts, 128, 4096)
        return execute(store, command, parts[1:], {})

    server = TCPServer(handler, Security(require_auth=False), timeout=0.2, clients=64)
    port = await server.start("127.0.0.1", 0)
    try:
        yield port
    finally:
        await server.close()


async def test_partial_pipeline_binary(server):
    raw, writer = await asyncio.open_connection("127.0.0.1", server)
    reader = Reader(raw)
    request = encode([b"SET", b"a\x00", b"\r\n\x00"])
    writer.write(request[:17])
    await writer.drain()
    writer.write(request[17:] + encode([b"GET", b"a\x00"]) + encode([b"GET", b"missing"]))
    await writer.drain()
    assert await reader.response() == "OK"
    assert await reader.response() == b"\r\n\x00"
    assert await reader.response() is None
    writer.close()
    await writer.wait_closed()


async def test_concurrent_increments_and_setnx(server):
    async def client():
        raw, writer = await asyncio.open_connection("127.0.0.1", server)
        reader = Reader(raw)
        writer.write(encode([b"SETNX", b"once", b"1"]) + encode([b"INCR", b"n"]) * 20)
        await writer.drain()
        first = await reader.response()
        values = [await reader.response() for _ in range(20)]
        writer.close()
        await writer.wait_closed()
        return first, values

    results = await asyncio.gather(*(client() for _ in range(24)))
    assert sum(first for first, _ in results) == 1
    assert sorted(n for _, values in results for n in values) == list(range(1, 481))


async def test_malformed_and_slow_connections(server):
    raw, writer = await asyncio.open_connection("127.0.0.1", server)
    writer.write(b"*1\r\n$2147483647\r\n")
    await writer.drain()
    with pytest.raises(RemoteError, match="bulk payload"):
        await Reader(raw).response()
    assert await raw.read() == b""
    writer.close()
    await writer.wait_closed()

    raw, writer = await asyncio.open_connection("127.0.0.1", server)
    writer.write(b"*1\r\n$4\r\nPI")
    await writer.drain()
    assert await asyncio.wait_for(raw.read(), 1) == b""
    writer.close()
    await writer.wait_closed()
