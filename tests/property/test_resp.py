import asyncio

from hypothesis import given
from hypothesis import strategies as st

from nexuskv.protocol.resp import Reader, encode


@given(st.lists(st.binary(max_size=100), min_size=1, max_size=20))
def test_binary_roundtrip(parts):
    async def roundtrip():
        stream = asyncio.StreamReader()
        stream.feed_data(encode(list(parts)))
        stream.feed_eof()
        assert await Reader(stream).command() == parts

    asyncio.run(roundtrip())
