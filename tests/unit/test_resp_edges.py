import asyncio

import pytest

from nexuskv.protocol.resp import ProtocolError, Reader, encode


def reader(payload, limit=2 << 20):
    stream = asyncio.StreamReader()
    stream.feed_data(payload)
    stream.feed_eof()
    return Reader(stream, limit=limit)


@pytest.mark.parametrize(
    "frame",
    [
        b"+not an array\r\n",
        b"*0\r\n",
        b"*1\r\n+PING\r\n",
        b"*1\r\n$-1\r\n",
        b"*1\r\n$4\r\nPINGXX",
        b"*9223372036854775808\r\n",
        b"*hi\r\n",
        b"*1\r\n" + b"x" * 5000 + b"\r\n",
    ],
)
async def test_bad_request_frames(frame):
    with pytest.raises(ProtocolError):
        await reader(frame).command()


async def test_aggregate_limit_and_nested_responses():
    with pytest.raises(ProtocolError, match="limit"):
        await reader(encode([b"PING", b"12345"]), limit=19).command()
    nested = [b"x", None, [b"y", "OK", b"", 7]]
    assert await reader(encode(nested)).response() == nested
    assert await reader(b"*-1\r\n").response() is None
    for frame in [b"*1025\r\n", b"^4\r\n", b"+\xff\r\n", b"*1\r\n" * 10 + b":1\r\n"]:
        with pytest.raises(ProtocolError):
            await reader(frame).response()
