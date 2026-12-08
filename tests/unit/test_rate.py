import asyncio

import pytest
from hypothesis import given
from hypothesis import strategies as st

from nexuskv.core.shard import Shard
from nexuskv.core.store import CommandError
from nexuskv.ratelimit.algorithms import Policy, consume
from nexuskv.ratelimit.engine import Limiter
from nexuskv.security import Principal


def test_fixed_allows_boundary_burst():
    policy = Policy("fixed", 5, 1000)
    result, state, _ = consume(policy, {}, 999, 5)
    assert result.allowed and result.remaining == 0
    result, _, _ = consume(policy, state, 999, 1)
    assert not result.allowed and result.retry_ms == 1
    result, _, _ = consume(policy, state, 1000, 5)
    assert result.allowed


def test_exact_and_approximate_boundaries():
    exact = Policy("sliding_log", 5, 1000)
    approx = Policy("sliding_counter", 5, 1000)
    _, log, _ = consume(exact, {}, 900, 5)
    _, counter, _ = consume(approx, {}, 900, 5)
    denied, _, _ = consume(exact, log, 1500, 2)
    assert not denied.allowed and denied.retry_ms == 400
    allowed, _, _ = consume(approx, counter, 1500, 2)
    assert allowed.allowed
    allowed, _, _ = consume(exact, log, 1900, 5)
    assert allowed.allowed


@given(st.lists(st.tuples(st.integers(0, 2000), st.integers(1, 7)), max_size=60))
def test_token_bucket_capacity(requests):
    policy = Policy("token_bucket", 7, 1000, 3)
    state = {}
    now = 0
    for elapsed, cost in requests:
        now += elapsed
        result, state, _ = consume(policy, state, now, cost)
        assert 0 <= result.remaining <= 7
        assert 0 <= state["q"] <= 7000
        if not result.allowed:
            assert result.retry_ms > 0


def test_backward_clock_and_dedup(clock):
    limiter = Limiter(clock, {"p": Policy("token_bucket", 2, 1000, 1)})
    first = limiter.check("alice", "p", 2, "abc", {})
    clock.utc -= 60_000
    assert limiter.check("alice", "p", 2, "abc", {}) == first
    with pytest.raises(CommandError, match="different cost"):
        limiter.check("alice", "p", 1, "abc", {})
    assert limiter.check("alice", "p", 1, None, {})[:3] == [0, 0, 1000]
    clock.advance(1000)
    assert limiter.check("alice", "p", 1, None, {})[0] == 1


def test_state_budget_fails_closed(clock):
    limiter = Limiter(clock, {"p": Policy("fixed", 1, 1000)}, budget=800)
    assert limiter.check("alice", "p", 1, None, {})[0] == 1
    with pytest.raises(CommandError, match="budget"):
        limiter.check("bob", "p", 1, None, {})
    assert limiter.check("alice", "p", 1, None, {})[0] == 0


async def test_atomic_rate_check(clock):
    shard = Shard(clock, {"p": Policy("fixed", 10, 1000)})
    args = [b"RATE_LIMIT", b"alice", b"p", b"1"]
    principal = Principal("alice", frozenset({"p"}))
    results = await asyncio.gather(*(shard.command(args, principal) for _ in range(80)))
    assert sum(result[0] for result in results) == 10
    with pytest.raises(CommandError, match="outside"):
        await shard.command(args, Principal("other", frozenset({"p"})))


def test_dedup_saturation_expires_without_resetting_active_quota(clock):
    limiter = Limiter(clock, {"p": Policy("fixed", 10, 10_000)}, dedup_slots=1, dedup_ms=100)
    changes = {}
    assert limiter.check("alice", "p", 1, "first", changes)[1] == 9
    with pytest.raises(CommandError, match="deduplication capacity"):
        limiter.check("alice", "p", 1, "second", {})
    clock.advance(100)
    assert limiter.check("alice", "p", 1, "second", {})[1] == 8
    clock.advance(10_000)
    assert limiter.sweep() == {"p:alice": None}
    assert limiter.used == 0


def test_policy_mutation_refuses_existing_state(clock):
    limiter = Limiter(clock, {"p": Policy("fixed", 10, 10_000)})
    limiter.check("alice", "p", 1, None, {})
    limiter.policies["p"] = Policy("token_bucket", 10, 10_000)
    with pytest.raises(CommandError, match="continuity"):
        limiter.check("alice", "p", 1, None, {})
