"""Bounded RESP2 codecs. Client commands are flat arrays of bulk strings."""

import asyncio
import re

from nexuskv.core.commands import Reply
from nexuskv.core.store import CommandError


class ProtocolError(ValueError):
    pass


class RemoteError(CommandError):
    pass


class Reader:
    def __init__(
        self,
        stream: asyncio.StreamReader,
        *,
        limit: int = 2 << 20,
        max_bulk: int = 1 << 20,
    ) -> None:
        self.stream = stream
        self.limit = limit
        self.max_bulk = max_bulk
        self.remaining = limit

    async def line(self) -> bytes:
        try:
            data = await self.stream.readuntil(b"\r\n")
        except asyncio.LimitOverrunError as exc:
            raise ProtocolError("unterminated header exceeds limit") from exc
        self.remaining -= len(data)
        if len(data) > 4096 or self.remaining < 0:
            raise ProtocolError("header exceeds limit")
        return data[:-2]

    @staticmethod
    def number(data: bytes) -> int:
        if len(data) > 20 or not re.fullmatch(rb"-?[0-9]+", data):
            raise ProtocolError("invalid RESP number")
        number = int(data)
        if not -(2**63) <= number < 2**63:
            raise ProtocolError("RESP integer out of range")
        return number

    async def bulk(self, size: int) -> bytes:
        if not 0 <= size <= min(self.max_bulk, self.remaining - 2):
            raise ProtocolError("bulk payload exceeds limit or has invalid length")
        data = await self.stream.readexactly(size + 2)
        self.remaining -= size + 2
        if not data.endswith(b"\r\n"):
            raise ProtocolError("invalid bulk termination")
        return data[:-2]

    async def command(self) -> list[bytes]:
        self.remaining = self.limit
        header = await self.line()
        if not header.startswith(b"*"):
            raise ProtocolError("expected command array")
        length = self.number(header[1:])
        if not 1 <= length <= 128:
            raise ProtocolError("invalid command array size")
        parts = []
        for _ in range(length):
            header = await self.line()
            if not header.startswith(b"$"):
                raise ProtocolError("expected bulk argument")
            parts.append(await self.bulk(self.number(header[1:])))
        return parts

    async def response(self) -> Reply:
        self.remaining = self.limit
        return await self._response(0)

    @staticmethod
    def ascii_reply(data: bytes) -> str:
        try:
            return data.decode("ascii")
        except UnicodeDecodeError as exc:
            raise ProtocolError("non-ASCII simple response") from exc

    async def _response(self, depth: int) -> Reply:
        if depth > 8:
            raise ProtocolError("array nesting exceeds limit")
        header = await self.line()
        prefix, data = header[:1], header[1:]
        if prefix == b"+":
            return self.ascii_reply(data)
        if prefix == b"-":
            code, _, message = self.ascii_reply(data).partition(" ")
            raise RemoteError(message, code)
        if prefix == b":":
            return self.number(data)
        if prefix == b"$":
            size = self.number(data)
            return None if size == -1 else await self.bulk(size)
        if prefix == b"*":
            length = self.number(data)
            if length == -1:
                return None
            if not 0 <= length <= 1024:
                raise ProtocolError("invalid array size")
            return [await self._response(depth + 1) for _ in range(length)]
        raise ProtocolError("unknown RESP type")


def encode(reply: Reply) -> bytes:
    if reply is None:
        return b"$-1\r\n"
    if isinstance(reply, bytes):
        return b"$%d\r\n%s\r\n" % (len(reply), reply)
    if isinstance(reply, str):
        assert "\r" not in reply and "\n" not in reply
        return b"+" + reply.encode("ascii") + b"\r\n"
    if isinstance(reply, int):
        return b":%d\r\n" % reply
    return b"*%d\r\n" % len(reply) + b"".join(map(encode, reply))


def error(reply: CommandError) -> bytes:
    line = f"{reply.code} {reply}".replace("\r", " ").replace("\n", " ")
    return b"-" + line.encode("ascii", "replace") + b"\r\n"


def response_size(reply: Reply) -> int:
    if reply is None:
        return 5
    if isinstance(reply, bytes):
        return len(reply) + len(str(len(reply))) + 5
    if isinstance(reply, list):
        return len(str(len(reply))) + 3 + sum(map(response_size, reply))
    return len(str(reply)) + 3
