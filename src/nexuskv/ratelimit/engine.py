"""Bounded per-principal quota state and persisted, expiring request deduplication."""

import heapq
from collections.abc import Mapping
from dataclasses import asdict
from typing import Any

from nexuskv.core.clock import Clock
from nexuskv.core.commands import Reply, integer
from nexuskv.core.store import CommandError
from nexuskv.persistence.journal import json_bytes
from nexuskv.security import NAME, Principal

from .algorithms import Decision, Policy

type RateChanges = dict[str, dict[str, Any] | None]


def authorize(args: list[bytes], principal: Principal) -> tuple[str, str, int, str | None]:
    try:
        identity, policy = (arg.decode("ascii") for arg in args[:2])
        request_id = args[3].decode("ascii") if len(args) == 4 else None
    except UnicodeError as exc:
        raise CommandError("invalid rate limit identifiers") from exc
    if not NAME.fullmatch(identity) or not NAME.fullmatch(policy):
        raise CommandError("invalid rate limit identifiers")
    if request_id is not None and not NAME.fullmatch(request_id):
        raise CommandError("invalid request identifier")
    if not principal.admin and (principal.identity != identity or policy not in principal.policies):
        raise CommandError("identity or policy is outside credential scope", "NOPERM")
    return identity, policy, integer(args[2]), request_id


class Limiter:
    def __init__(
        self,
        clock: Clock,
        policies: dict[str, Policy],
        budget: int = 4 << 20,
        dedup_ms: int = 30_000,
        dedup_slots: int = 64,
    ) -> None:
        self.clock = clock
        self.policies = dict(policies)
        self.budget = budget
        self.dedup_ms = dedup_ms
        self.dedup_slots = dedup_slots
        self.anchor = clock.wall() - clock.monotonic()
        self.states: dict[str, dict[str, Any]] = {}
        self.sizes: dict[str, int] = {}
        self.heap: list[tuple[int, int, str]] = []
        self.versions: dict[str, int] = {}
        self.version = 0
        self.used = 0
        self.allowed = self.rejected = self.unavailable = 0

    def now(self) -> int:
        return self.anchor + self.clock.monotonic()

    def apply(self, changes: Mapping[str, dict[str, Any] | None]) -> None:
        for key, state in changes.items():
            self.used -= self.sizes.pop(key, 0)
            if state is None:
                self.states.pop(key, None)
                self.versions.pop(key, None)
                continue
            self.sizes[key] = len(json_bytes(state)) + len(key) + 256
            self.used += self.sizes[key]
            self.states[key] = state
            self.version += 1
            self.versions[key] = self.version
            heapq.heappush(self.heap, (state["expiry"], self.version, key))
        if len(self.heap) > max(128, 3 * len(self.states)):
            self.heap = [
                (state["expiry"], self.versions[key], key) for key, state in self.states.items()
            ]
            heapq.heapify(self.heap)

    def sweep(self, limit: int = 128) -> RateChanges:
        changes: RateChanges = {}
        now = self.now()
        for _ in range(limit):
            if not self.heap or self.heap[0][0] > now:
                break
            _, version, key = heapq.heappop(self.heap)
            if self.versions.get(key) == version:
                changes[key] = None
        self.apply(changes)
        return changes

    def check(
        self,
        identity: str,
        name: str,
        cost: int,
        request_id: str | None,
        changes: RateChanges,
    ) -> Reply:
        from .algorithms import consume

        policy = self.policies.get(name)
        if policy is None or not 1 <= cost <= policy.capacity:
            raise CommandError("unknown policy or invalid request cost")
        key = f"{name}:{identity}"
        old = self.states.get(key, {})
        fingerprint = asdict(policy)
        if old and old["policy"] != fingerprint:
            self.unavailable += 1
            raise CommandError("rate policy state continuity unavailable", "UNAVAILABLE")
        now = max(self.now(), old.get("last", 0))
        dedup = {rid: item for rid, item in old.get("dedup", {}).items() if item[0] > now}
        if request_id is not None and request_id in dedup:
            _, old_cost, result = dedup[request_id]
            if old_cost != cost:
                raise CommandError("request identifier already used with a different cost")
            return result
        if request_id is not None and len(dedup) >= self.dedup_slots:
            self.unavailable += 1
            raise CommandError("request deduplication capacity exhausted", "UNAVAILABLE")
        decision, data, expiry = consume(policy, old.get("data", {}), now, cost)
        result = self.reply(decision, name, policy.algorithm)
        if request_id is not None:
            dedup[request_id] = [now + self.dedup_ms, cost, result]
        expiry = max(expiry, *(item[0] for item in dedup.values()), now)
        new = {"last": now, "data": data, "dedup": dedup, "expiry": expiry, "policy": fingerprint}
        size = len(json_bytes(new)) + len(key) + 256
        if self.used - self.sizes.get(key, 0) + size > self.budget:
            self.unavailable += 1
            raise CommandError("rate limit state budget exhausted", "UNAVAILABLE")
        self.apply({key: new})
        changes[key] = new
        self.allowed += int(decision.allowed)
        self.rejected += int(not decision.allowed)
        return result

    @staticmethod
    def reply(decision: Decision, policy: str, algorithm: str) -> list[Reply]:
        return [
            int(decision.allowed),
            decision.remaining,
            decision.retry_ms,
            decision.reset_ms,
            policy,
            algorithm,
        ]
