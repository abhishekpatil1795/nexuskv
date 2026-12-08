"""Single-owner command serialization and the resolved state-change stream."""

import asyncio
import base64
import logging
import time
from collections import deque
from collections.abc import Coroutine, Mapping
from typing import Any, TypeVar

from nexuskv.persistence.journal import Corruption, Journal, json_bytes
from nexuskv.ratelimit.algorithms import Policy
from nexuskv.ratelimit.engine import Limiter, RateChanges, authorize
from nexuskv.security import Principal

from .clock import Clock
from .commands import Reply, execute, validate
from .store import Changes, CommandError, Entry, Store

log = logging.getLogger(__name__)
T = TypeVar("T")
type Effect = dict[str, Any]
type Record = tuple[int, Effect]


def binary(value: bytes) -> str:
    return base64.b64encode(value).decode("ascii")


def unbinary(value: str) -> bytes:
    return base64.b64decode(value, validate=True)


def effects(kv: Changes, rate: Mapping[str, dict[str, Any] | None]) -> Effect:
    return {
        "kv": [
            [binary(key), None if entry is None else [binary(entry.value), entry.deadline]]
            for key, entry in kv.items()
        ],
        "rate": [[key, state] for key, state in rate.items()],
    }


def decoded(body: Effect) -> tuple[Changes, RateChanges]:
    try:
        kv: Changes = {}
        for key, entry in body["kv"]:
            raw = unbinary(key)
            if not raw or raw in kv:
                raise ValueError("empty or duplicate key")
            if entry is None:
                kv[raw] = None
                continue
            value, deadline = entry
            if deadline is not None and (type(deadline) is not int or deadline < 0):
                raise ValueError("invalid deadline")
            kv[raw] = Entry(unbinary(value), deadline)
        rate: RateChanges = {}
        for key, state in body["rate"]:
            if (
                not isinstance(key, str)
                or key in rate
                or ":" not in key
                or (
                    state is not None
                    and (
                        not isinstance(state, dict)
                        or type(state.get("expiry")) is not int
                        or type(state.get("last")) is not int
                        or state["expiry"] < state["last"]
                        or not all(
                            isinstance(state.get(name), dict)
                            for name in ("data", "dedup", "policy")
                        )
                    )
                )
            ):
                raise ValueError("invalid rate state")
            rate[key] = state
        return kv, rate
    except (TypeError, ValueError, KeyError) as exc:
        raise Corruption("invalid state change record") from exc


class Shard:
    def __init__(
        self,
        clock: Clock,
        policies: dict[str, Policy],
        *,
        epoch: int = 1,
        primary: bool = True,
        journal: Journal | None = None,
        budget: int = 16 << 20,
        rate_budget: int = 4 << 20,
        eviction: str = "lru",
        max_key: int = 1024,
        max_value: int = 1 << 20,
        backlog_bytes: int = 8 << 20,
        require_ack: bool = False,
        rate_blocked: bool = False,
    ) -> None:
        self.clock = clock
        self.store = Store(clock, budget, eviction)
        self.limiter = Limiter(clock, policies, rate_budget)
        self.primary = primary
        self.epoch = epoch
        self.offset = 0
        self.journal = journal
        self.max_key = max_key
        self.max_value = max_value
        self.require_ack = require_ack
        self.rate_blocked = rate_blocked
        self.lock = asyncio.Lock()
        self.ack_event = asyncio.Condition()
        self.acked = 0
        self.heartbeat = 0.0
        self.upstream_offset = 0
        self.fault = False
        self.backlog: deque[tuple[int, Effect, int]] = deque()
        self.backlog_bytes = backlog_bytes
        self.backlog_used = 0
        self.jobs: set[asyncio.Task[Any]] = set()
        self.snapshot_seconds = self.recovery_seconds = 0.0
        self.persistence_failures = self.repaired_bytes = 0
        start = time.monotonic()
        if journal is not None:
            for term, offset, body in journal.recover():
                if term != epoch:
                    raise Corruption("journal epoch differs from configured epoch")
                self.apply(body)
                self.offset = offset
            self.repaired_bytes = journal.repaired_bytes
            if primary and journal.uncertain.exists():
                self.rate_blocked = True
        self.recovered_expiries: Changes = {}
        if primary:
            # Expired entries are excluded during recovery. An expiry needs no
            # relative-time replay so older snapshots cannot prolong its TTL.
            while self.store.heap and self.store.heap[0][0] <= clock.monotonic():
                self.recovered_expiries.update(self.store.sweep())
        self.recovery_seconds = time.monotonic() - start
        self.validate_capacity()

    def validate_capacity(self) -> None:
        if self.store.used > self.store.budget or self.limiter.used > self.limiter.budget:
            raise Corruption("restored state exceeds configured memory budgets")
        if any(
            len(key) > self.max_key or len(slot.entry.value) > self.max_value
            for key, slot in self.store.data.items()
        ):
            raise Corruption("restored entry exceeds configured key or value limits")

    def apply(self, body: Effect) -> None:
        kv, rate = decoded(body)
        self.store.apply(kv)
        self.limiter.apply(rate)

    def image(self) -> Effect:
        return effects(
            {key: self.store.data[key].entry for key in self.store.lru}, self.limiter.states
        )

    def available(self) -> None:
        if self.fault:
            raise CommandError(
                "shard paused after a persistence or replication failure", "UNAVAILABLE"
            )

    async def owned(self, work: Coroutine[Any, Any, T]) -> T:
        if len(self.jobs) >= 2048:
            work.close()
            raise CommandError("too many pending shard operations", "BUSY")
        task = asyncio.create_task(work)
        self.jobs.add(task)
        task.add_done_callback(self.finish)
        return await asyncio.shield(task)

    def finish(self, task: asyncio.Task[Any]) -> None:
        self.jobs.discard(task)
        if not task.cancelled():
            task.exception()  # Observe exceptions even after a disconnected caller.

    async def close(self) -> None:
        while self.jobs:
            await asyncio.gather(*self.jobs, return_exceptions=True)
        if self.journal is not None and not self.fault:
            await asyncio.to_thread(self.journal.sync, force=True)

    async def disk(self, fn: Any, *args: Any, **kwargs: Any) -> None:
        try:
            await asyncio.to_thread(fn, *args, **kwargs)
        except (OSError, ValueError) as exc:
            self.persistence_failures += 1
            self.fault = True
            log.error("persistence_failed operation=%s", fn.__name__, exc_info=exc)
            raise CommandError(
                "persistence failed; outcome may be ambiguous", "UNAVAILABLE"
            ) from exc

    async def commit(self, body: Effect) -> None:
        offset = self.offset + 1
        size = len(json_bytes(body)) + 112
        if self.journal is not None:
            await self.disk(
                self.journal.append, self.epoch, offset, body, durable=bool(body["rate"])
            )
        self.offset = offset
        self.backlog.append((offset, body, size))
        self.backlog_used += size
        while self.backlog and self.backlog_used > self.backlog_bytes:
            self.backlog_used -= self.backlog.popleft()[2]

    async def command(
        self, parts: list[bytes], principal: Principal, ack_timeout: float = 2
    ) -> Reply:
        return await self.owned(self._command(parts, principal, ack_timeout))

    async def _command(self, parts: list[bytes], principal: Principal, ack_timeout: float) -> Reply:
        command, _ = validate(parts, self.max_key, self.max_value)
        if not self.primary:
            raise CommandError("authoritative primary required", "STALE")
        async with self.lock:
            self.available()
            kv, self.recovered_expiries = self.recovered_expiries, {}
            rate: RateChanges = {}
            failure = None
            reply: Reply = None
            try:
                if command == b"RATE_LIMIT":
                    scope = authorize(parts[1:], principal)
                    if self.rate_blocked:
                        raise CommandError("rate state continuity is unverified", "UNAVAILABLE")
                    rate = self.limiter.sweep()
                    reply = self.limiter.check(*scope, rate)
                else:
                    reply = execute(self.store, command, parts[1:], kv, self.max_value)
            except CommandError as exc:
                failure = exc
            if kv or rate:
                await self.commit(effects(kv, rate))
            offset = self.offset
        if failure is not None:
            raise failure
        if self.require_ack and (kv or rate or command == b"RATE_LIMIT"):
            try:
                async with asyncio.timeout(ack_timeout), self.ack_event:
                    await self.ack_event.wait_for(
                        lambda: self.acked >= offset and time.monotonic() - self.heartbeat < 5
                    )
            except TimeoutError as exc:
                raise CommandError(
                    "replica acknowledgement timed out; outcome ambiguous", "UNAVAILABLE"
                ) from exc
        return reply

    async def upkeep(self) -> None:
        await self.owned(self._upkeep())

    async def _upkeep(self) -> None:
        async with self.lock:
            self.available()
            if self.primary:
                kv = self.recovered_expiries | self.store.sweep()
                self.recovered_expiries = {}
                rate = self.limiter.sweep()
                if kv or rate:
                    await self.commit(effects(kv, rate))
            if self.journal is not None:
                await self.disk(self.journal.sync)

    async def snapshot(self) -> None:
        await self.owned(self._snapshot())

    async def _snapshot(self) -> None:
        async with self.lock:
            self.available()
            start = time.monotonic()
            if self.journal is not None:
                await self.disk(self.journal.install, self.epoch, self.offset, self.image())
            self.snapshot_seconds = time.monotonic() - start

    def status(self) -> dict[str, Any]:
        lag = (
            self.offset - self.acked if self.primary else max(0, self.upstream_offset - self.offset)
        )
        return {
            "primary": self.primary,
            "available": not self.fault,
            "epoch": self.epoch,
            "offset": self.offset,
            "ack_offset": self.acked,
            "replication_lag": lag,
            "heartbeat_age_seconds": max(0.0, time.monotonic() - self.heartbeat)
            if self.heartbeat
            else None,
            "keys": len(self.store.data),
            "cache_bytes": self.store.used,
            "rate_bytes": self.limiter.used,
            "hits": self.store.hits,
            "misses": self.store.misses,
            "expired": self.store.expired,
            "evicted": self.store.evicted,
            "rate_allowed": self.limiter.allowed,
            "rate_rejected": self.limiter.rejected,
            "rate_unavailable": self.limiter.unavailable,
            "rate_blocked": self.rate_blocked,
            "persistence_failures": self.persistence_failures,
            "snapshot_seconds": self.snapshot_seconds,
            "recovery_seconds": self.recovery_seconds,
            "repaired_bytes": self.repaired_bytes,
        }

    async def pull(self, offset: int, fresh: bool) -> dict[str, Any]:
        """A replica reports its applied offset before requesting subsequent records."""
        async with self.lock:
            self.available()
            if not self.primary or offset < 0 or offset > self.offset:
                raise CommandError("invalid replication source or offset", "STALE")
            async with self.ack_event:
                self.heartbeat = time.monotonic()
                self.acked = offset if not fresh else 0
                self.ack_event.notify_all()
            first = self.backlog[0][0] if self.backlog else self.offset + 1
            base: dict[str, Any] = {"epoch": self.epoch, "latest": self.offset}
            if fresh or offset + 1 < first:
                return base | {"image": self.image()}
            batch: list[Record] = []
            size = 0
            for sequence, value, length in self.backlog:
                if sequence <= offset:
                    continue
                if batch and size + length > 4 << 20:
                    break
                batch.append((sequence, value))
                size += length
            return base | {"records": batch}

    async def receive(self, message: dict[str, Any]) -> None:
        await self.owned(self._receive(message))

    async def _receive(self, message: dict[str, Any]) -> None:
        async with self.lock:
            self.available()
            if self.primary or self.epoch != message["epoch"]:
                raise CommandError("stale replication epoch", "STALE")
            target = message["latest"]
            if target < self.offset:
                raise CommandError("upstream offset moved backwards", "STALE")
            if "image" in message:
                kv, rate = decoded(message["image"])
                old_store, old_limiter = self.store, self.limiter
                self.store = Store(self.clock, old_store.budget, old_store.eviction)
                self.limiter = Limiter(self.clock, old_limiter.policies, old_limiter.budget)
                try:
                    self.store.apply(kv)
                    self.limiter.apply(rate)
                    self.validate_capacity()
                except (Corruption, ValueError):
                    self.store, self.limiter = old_store, old_limiter
                    raise
                if self.journal is not None:
                    await self.disk(self.journal.install, self.epoch, target, message["image"])
                self.offset = target
            else:
                for sequence, body in message["records"]:
                    if sequence <= self.offset:
                        continue
                    if sequence != self.offset + 1 or sequence > target:
                        raise CommandError("replication offset gap", "RESYNC")
                    self.apply(body)
                    try:
                        self.validate_capacity()
                    except Corruption:
                        self.fault = True
                        raise
                    if self.journal is not None:
                        await self.disk(
                            self.journal.append,
                            self.epoch,
                            sequence,
                            body,
                            durable=bool(body["rate"]),
                        )
                    self.offset = sequence
            self.heartbeat = time.monotonic()
            self.upstream_offset = target
