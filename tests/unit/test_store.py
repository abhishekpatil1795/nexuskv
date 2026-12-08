import pytest

from nexuskv.core.commands import execute, validate
from nexuskv.core.store import CommandError, Store


def run(store, *parts):
    command, _ = validate(list(parts), 128, 1024)
    return execute(store, command, list(parts[1:]), {})


def test_semantics(clock):
    store = Store(clock)
    assert run(store, b"PING") == "PONG"
    assert run(store, b"PING", b"\x00") == b"\x00"
    assert run(store, b"GET", b"a") is None
    assert run(store, b"PTTL", b"a") == -2
    assert run(store, b"SET", b"a", b"", b"NX", b"PX", b"1500") == "OK"
    assert run(store, b"GET", b"a") == b""
    assert run(store, b"TTL", b"a") == 1
    assert run(store, b"SETNX", b"a", b"z") == 0
    assert run(store, b"SET", b"m", b"z", b"XX") is None
    assert run(store, b"SET", b"a", b"z", b"KEEPTTL") == "OK"
    assert run(store, b"PTTL", b"a") == 1500
    assert run(store, b"PERSIST", b"a") == 1
    assert run(store, b"PERSIST", b"a") == 0
    assert run(store, b"PTTL", b"a") == -1
    assert run(store, b"INCR", b"n") == 1
    assert run(store, b"DECR", b"n") == 0
    assert run(store, b"MSET", b"a", b"\r\n", b"b", b"\xff") == "OK"
    assert run(store, b"MGET", b"a", b"missing", b"b") == [b"\r\n", None, b"\xff"]
    assert run(store, b"EXISTS", b"a", b"a", b"b") == 3
    assert run(store, b"DEL", b"a", b"a", b"missing") == 1
    assert run(store, b"EXPIRE", b"b", b"0") == 1
    assert run(store, b"DBSIZE") == 1
    assert run(store, b"SCAN", b"0", b"1") == [1, []]
    assert run(store, b"SCAN", b"1") == [0, [b"n"]]
    assert b"keys:1" in run(store, b"INFO")


def test_expiry_renewal_and_clock_adjustment(clock):
    store = Store(clock)
    run(store, b"SET", b"a", b"2", b"PX", b"100")
    clock.advance(50)
    run(store, b"PEXPIRE", b"a", b"100")
    clock.advance(50)
    assert not store.sweep()
    clock.utc -= 1000
    assert run(store, b"INCR", b"a") == 3
    assert run(store, b"PTTL", b"a") == 50
    clock.advance(50)
    assert store.sweep() == {b"a": None}
    assert not store.data


def test_stale_heap_is_bounded(clock):
    store = Store(clock)
    for _ in range(600):
        run(store, b"SET", b"a", b"v", b"PX", b"2000")
    assert len(store.heap) <= 128
    assert store.expiring == 1


def test_lru_and_atomic_rejection(clock):
    store = Store(clock, budget=400, eviction="lru")
    run(store, b"MSET", b"a", b"v", b"b", b"v")
    run(store, b"GET", b"a")
    run(store, b"SET", b"c", b"v")
    assert list(store.lru) == [b"a", b"c"]
    with pytest.raises(CommandError, match="budget"):
        run(store, b"MSET", b"c", b"x" * 400, b"d", b"v")
    assert list(store.lru) == [b"a", b"c"]
    assert run(store, b"GET", b"c") == b"v"


@pytest.mark.parametrize("value", [b"9223372036854775807", b"x", b"9223372036854775808"])
def test_invalid_increment_leaves_value(clock, value):
    store = Store(clock)
    run(store, b"SET", b"n", value)
    with pytest.raises(CommandError):
        run(store, b"INCR", b"n")
    assert run(store, b"GET", b"n") == value


def test_new_ttl_uses_monotonic_elapsed_time_after_wall_correction(clock):
    store = Store(clock)
    run(store, b"SET", b"k", b"value", b"PX", b"100")
    clock.advance(50)
    clock.utc -= 50
    run(store, b"PEXPIRE", b"k", b"100")
    clock.advance(50)
    assert run(store, b"PTTL", b"k") == 50
