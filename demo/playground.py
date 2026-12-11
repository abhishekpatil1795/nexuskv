"""Browser adapter for the same Python modules used by the NexusKV server."""

import json
from dataclasses import dataclass

from nexuskv.cluster.hashing import Ring
from nexuskv.core.commands import execute, validate
from nexuskv.core.store import CommandError, Store
from nexuskv.ratelimit.algorithms import ALGORITHMS, Policy
from nexuskv.ratelimit.engine import Limiter, authorize
from nexuskv.security import Principal


@dataclass
class DemoClock:
    elapsed: int = 0

    def wall(self) -> int:
        return 1_700_000_000_000 + self.elapsed

    def monotonic(self) -> int:
        return self.elapsed


class Playground:
    def __init__(self) -> None:
        self.clock = DemoClock()
        self.ring = Ring(["Shard 1", "Shard 2", "Shard 3"])
        self.stores = {f"Shard {i}": Store(self.clock, eviction="lru") for i in (1, 2, 3)}
        self.principal = Principal("visitor", ALGORITHMS)
        policies = {name: Policy(name, 5, 10_000) for name in ALGORITHMS}
        self.limiters = {shard: Limiter(self.clock, policies) for shard in self.stores}

    def run(self, request: dict) -> dict:
        action = request["action"]
        if action == "reset":
            self.__init__()
            return {"reply": "Session reset"}
        if action == "advance":
            self.clock.elapsed += 10_000
            for store in self.stores.values():
                store.sweep()
            for limiter in self.limiters.values():
                limiter.sweep()
            return {"reply": "Clock advanced by 10 seconds"}
        if action == "rate":
            policy = request["policy"]
            identity, name, cost, request_id = authorize(
                [b"visitor", policy.encode(), b"1"], self.principal
            )
            shard = self.ring.route(f"{name}:{identity}".encode())
            decision = self.limiters[shard].check(identity, name, cost, request_id, {})
            allowed, remaining, retry, *_ = decision
            return {
                "reply": "Allowed" if allowed else "Rate limited",
                "shard": shard,
                "remaining": remaining,
                "retry_ms": retry,
            }
        key = request["key"].encode()
        command = action.upper().encode()
        args = [key]
        if action == "set":
            args.append(request["value"].encode())
            if request["ttl"]:
                args += [b"EX", request["ttl"].encode()]
        command, _ = validate([command, *args], 160, 4096)
        shard = self.ring.route(key)
        reply = execute(self.stores[shard], command, args, {})
        return {
            "reply": reply.decode() if isinstance(reply, bytes) else reply,
            "shard": shard,
        }


playground = Playground()


def dispatch(serialized: str) -> str:
    request = json.loads(serialized)
    try:
        result = playground.run(request)
    except CommandError as exc:
        result = {"error": str(exc)}
    result["elapsed"] = playground.clock.elapsed // 1000
    result["keys"] = sum(len(store.data) for store in playground.stores.values())
    return json.dumps(result)
