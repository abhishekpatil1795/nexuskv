"""Async TCP service with frame deadlines and transport backpressure."""

import asyncio
import logging
import ssl
from collections.abc import Awaitable, Callable
from contextlib import suppress

from nexuskv.core.commands import Reply
from nexuskv.core.store import CommandError
from nexuskv.protocol.resp import ProtocolError, Reader, encode, error, response_size
from nexuskv.security import Principal, Security

log = logging.getLogger(__name__)
type Handler = Callable[[list[bytes], Principal], Awaitable[Reply]]


class TCPServer:
    def __init__(
        self,
        execute: Handler,
        security: Security,
        *,
        clients: int = 1200,
        timeout: float = 10,
        frame_limit: int = 2 << 20,
        max_bulk: int = 1 << 20,
    ) -> None:
        self.execute = execute
        self.security = security
        self.clients = clients
        self.timeout = timeout
        self.frame_limit = frame_limit
        self.max_bulk = max_bulk
        self.listener: asyncio.Server | None = None
        self.tasks: set[asyncio.Task[None]] = set()

    async def start(self, host: str, port: int, tls: ssl.SSLContext | None = None) -> int:
        self.listener = await asyncio.start_server(
            self.accept,
            host,
            port,
            limit=8192,
            ssl=tls,
            ssl_handshake_timeout=self.timeout if tls else None,
        )
        return int(self.listener.sockets[0].getsockname()[1])

    def accept(self, incoming: asyncio.StreamReader, outgoing: asyncio.StreamWriter) -> None:
        if len(self.tasks) >= self.clients:
            outgoing.close()
            return
        task = asyncio.create_task(self.connection(incoming, outgoing))
        self.tasks.add(task)
        task.add_done_callback(self.finish)

    def finish(self, task: asyncio.Task[None]) -> None:
        self.tasks.discard(task)
        if not task.cancelled() and (exc := task.exception()):
            log.error("tcp_connection_failed", exc_info=exc)

    async def connection(
        self,
        incoming: asyncio.StreamReader,
        outgoing: asyncio.StreamWriter,
    ) -> None:
        reader = Reader(incoming, limit=self.frame_limit, max_bulk=max(self.max_bulk, 512))
        principal = self.security.initial()
        outgoing.transport.set_write_buffer_limits(high=65536)
        try:
            while True:
                malformed = False
                try:
                    parts = await asyncio.wait_for(reader.command(), self.timeout)
                    if parts[0].upper() == b"AUTH":
                        if len(parts) != 2 or len(parts[1]) > 512:
                            raise CommandError("invalid AUTH arguments")
                        principal = None
                        principal = self.security.authenticate(parts[1])
                        reply: Reply = "OK"
                    elif principal is None:
                        raise CommandError("authentication required", "NOAUTH")
                    else:
                        reply = await self.execute(parts, principal)
                    if response_size(reply) > self.frame_limit:
                        raise CommandError("response exceeds configured frame limit", "LIMIT")
                    payload = encode(reply)
                except ProtocolError as exc:
                    malformed = True
                    payload = error(CommandError(str(exc), "PROTO"))
                except CommandError as exc:
                    payload = error(exc)
                outgoing.write(payload)
                await asyncio.wait_for(outgoing.drain(), self.timeout)
                if malformed:
                    break
        except (asyncio.IncompleteReadError, ConnectionError, TimeoutError):
            return
        finally:
            outgoing.close()
            with suppress(ConnectionError, TimeoutError):
                await asyncio.wait_for(outgoing.wait_closed(), self.timeout)

    async def close(self) -> None:
        if self.listener is not None:
            self.listener.close()
            await self.listener.wait_closed()
        for task in self.tasks.copy():
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
