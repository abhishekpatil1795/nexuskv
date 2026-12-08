"""Async TCP SDK and persistent interactive client."""

import argparse
import asyncio
import os
import shlex
import ssl
from contextlib import suppress
from types import TracebackType

from .core.commands import Reply
from .protocol.resp import ProtocolError, Reader, RemoteError, encode


class ConnectionFailure(ConnectionError):
    """The command was never sent."""


class AmbiguousOutcome(ConnectionError):
    """The command may have reached the primary. The client does not retry."""


class Client:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 6380,
        *,
        token: str = "",
        timeout: float = 6,
        tls: ssl.SSLContext | None = None,
    ) -> None:
        self.host, self.port, self.timeout, self.token = host, port, timeout, token
        self.tls = tls
        self.reader: Reader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.lock = asyncio.Lock()

    async def __aenter__(self) -> "Client":
        await self.open()
        return self

    async def __aexit__(
        self,
        _exc_type: type[BaseException] | None,
        _exc: BaseException | None,
        _traceback: TracebackType | None,
    ) -> None:
        await self.close()

    async def open(self) -> None:
        if self.writer is not None:
            return
        try:
            incoming, self.writer = await asyncio.wait_for(
                asyncio.open_connection(self.host, self.port, ssl=self.tls),
                self.timeout,
            )
        except (OSError, TimeoutError) as exc:
            raise ConnectionFailure("could not establish TCP connection") from exc
        self.reader = Reader(incoming)
        if self.token:
            try:
                await self.exchange([b"AUTH", self.token.encode()])
            except AmbiguousOutcome as exc:
                raise ConnectionFailure("authentication exchange did not complete") from exc
            except BaseException:
                await self.close()
                raise

    async def close(self) -> None:
        writer, self.writer, self.reader = self.writer, None, None
        if writer:
            writer.close()
            with suppress(OSError, TimeoutError):
                await asyncio.wait_for(writer.wait_closed(), self.timeout)

    async def execute(self, *args: bytes | str | int) -> Reply:
        async with self.lock:
            await self.open()
            return await self.exchange(
                [item if isinstance(item, bytes) else str(item).encode() for item in args]
            )

    async def exchange(self, parts: list[bytes]) -> Reply:
        assert self.reader and self.writer
        try:
            async with asyncio.timeout(self.timeout):
                self.writer.write(encode(list(parts)))
                await self.writer.drain()
                return await self.reader.response()
        except asyncio.CancelledError:
            await self.close()
            raise
        except (OSError, TimeoutError, asyncio.IncompleteReadError, ProtocolError) as exc:
            await self.close()
            raise AmbiguousOutcome(
                "connection ended after sending; command may have committed"
            ) from exc


async def interact(args: argparse.Namespace) -> None:
    tls = ssl.create_default_context(cafile=args.ca) if args.tls else None
    async with Client(
        args.host, args.port, token=os.getenv("NEXUS_CLIENT_TOKEN", ""), tls=tls
    ) as client:
        if args.command:
            print(repr(await client.execute(*args.command)))
            return
        while True:
            try:
                line = await asyncio.to_thread(input, "nexus> ")
            except EOFError:
                break
            try:
                parts = shlex.split(line)
                if parts and parts[0].lower() in {"quit", "exit"}:
                    break
                if parts:
                    print(repr(await client.execute(*parts)))
            except (ValueError, RemoteError, ConnectionError) as exc:
                print(f"{type(exc).__name__} {exc}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6380)
    parser.add_argument("--tls", action="store_true")
    parser.add_argument("--ca")
    parser.add_argument("command", nargs="*")
    args = parser.parse_args()
    try:
        asyncio.run(interact(args))
    except (ConnectionError, RemoteError) as exc:
        parser.exit(1, f"{type(exc).__name__} {exc}\n")
