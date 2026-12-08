"""Pure policy transitions. Time and fixed-point quanta are integer milliseconds."""

from collections import deque
from dataclasses import dataclass
from typing import Any

ALGORITHMS = frozenset({"fixed", "sliding_log", "sliding_counter", "token_bucket"})


@dataclass(frozen=True, slots=True)
class Policy:
    algorithm: str
    capacity: int
    window_ms: int
    refill_per_second: int = 1

    def __post_init__(self) -> None:
        if (
            self.algorithm not in ALGORITHMS
            or not 1 <= self.capacity <= 10_000
            or not 1 <= self.window_ms <= 86_400_000
            or not 1 <= self.refill_per_second <= 10_000
        ):
            raise ValueError("invalid rate policy")


@dataclass(frozen=True, slots=True)
class Decision:
    allowed: bool
    remaining: int
    retry_ms: int
    reset_ms: int


def ceildiv(numerator: int, denominator: int) -> int:
    return -(-numerator // denominator)


def consume(
    policy: Policy,
    state: dict[str, Any],
    now: int,
    cost: int,
) -> tuple[Decision, dict[str, Any], int]:
    limit, width = policy.capacity, policy.window_ms
    if policy.algorithm == "token_bucket":
        cap = limit * 1000
        quanta = min(
            cap, state.get("q", cap) + (now - state.get("t", now)) * policy.refill_per_second
        )
        allowed = quanta >= cost * 1000
        if allowed:
            quanta -= cost * 1000
        retry = 0 if allowed else ceildiv(cost * 1000 - quanta, policy.refill_per_second)
        reset = ceildiv(cap - quanta, policy.refill_per_second)
        return Decision(allowed, quanta // 1000, retry, reset), {"q": quanta, "t": now}, now + reset

    if policy.algorithm == "sliding_log":
        events: deque[tuple[int, int]] = deque(map(tuple, state.get("events", [])))
        used: int = state.get("used", 0)
        while events and events[0][0] <= now - width:
            used -= events.popleft()[1]
        allowed = used + cost <= limit
        retry = 0
        if allowed:
            events.append((now, cost))
            used += cost
        else:
            freed = 0
            for timestamp, units in events:
                freed += units
                if used + cost - freed <= limit:
                    retry = timestamp + width - now
                    break
        expiry = events[-1][0] + width
        return (
            Decision(allowed, limit - used, retry, expiry - now),
            {"events": list(events), "used": used},
            expiry,
        )

    start = now - now % width
    old_start = state.get("start", start)
    current = state.get("cur", 0) if old_start == start else 0
    if policy.algorithm == "fixed":
        allowed = current + cost <= limit
        current += cost if allowed else 0
        reset = start + width - now
        return (
            Decision(allowed, limit - current, 0 if allowed else reset, reset),
            {"start": start, "cur": current},
            start + width,
        )

    if old_start == start:
        previous = state.get("prev", 0)
    elif old_start == start - width:
        previous = state.get("cur", 0)
    else:
        previous = 0
    elapsed = now - start
    weighted = current * width + previous * (width - elapsed)
    allowed = weighted + cost * width <= limit * width
    retry = 0
    if allowed:
        current += cost
        weighted += cost * width
    elif current + cost <= limit and previous:
        retry = ceildiv((current + previous + cost - limit) * width, previous) - elapsed
    else:
        retry = width - elapsed
        if current + cost > limit:
            retry += ceildiv((current + cost - limit) * width, current)
    expiry = start + width * (2 if current else 1)
    return (
        Decision(allowed, limit - ceildiv(weighted, width), retry, expiry - now),
        {"start": start, "cur": current, "prev": previous},
        expiry,
    )
