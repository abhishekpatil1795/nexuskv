from hypothesis import given
from hypothesis import strategies as st

from nexuskv.core.clock import SystemClock
from nexuskv.core.commands import execute
from nexuskv.core.lru import LRU
from nexuskv.core.store import Store

keys = st.binary(min_size=1, max_size=2)
actions = st.lists(
    st.tuples(st.sampled_from([b"SET", b"GET", b"DEL"]), keys, st.binary(max_size=5))
)


@given(actions)
def test_reference_map(operations):
    store = Store(SystemClock())
    model = {}
    for command, key, value in operations:
        if command == b"SET":
            assert execute(store, command, [key, value], {}) == "OK"
            model[key] = value
        elif command == b"DEL":
            assert execute(store, command, [key], {}) == int(key in model)
            model.pop(key, None)
        else:
            assert execute(store, command, [key], {}) == model.get(key)
        assert {key: slot.entry.value for key, slot in store.data.items()} == model


@given(st.lists(st.tuples(st.booleans(), keys)))
def test_lru_links(operations):
    lru = LRU()
    model = {}
    for touch, key in operations:
        model.pop(key, None)
        if touch:
            lru.touch(key)
            model[key] = True
        else:
            lru.remove(key)
        assert list(lru) == list(model)
        assert set(lru.links) == set(model)
        link = lru.tail
        backwards = []
        while link:
            backwards.append(link.key)
            link = link.prev
        assert backwards == list(reversed(model))


@given(st.lists(st.tuples(st.integers(0, 20), st.integers(0, 25)), max_size=80))
def test_expiration_driven_by_elapsed_time(events):
    class Clock:
        now = 0

        def wall(self):
            return 1_700_000_000_000 + self.now

        def monotonic(self):
            return self.now

    clock = Clock()
    store = Store(clock)
    expires = None
    for elapsed, ttl in events:
        clock.now += elapsed
        store.sweep()
        if ttl:
            execute(store, b"SET", [b"k", b"", b"PX", str(ttl).encode()], {})
            expires = clock.now + ttl
        observed = execute(store, b"GET", [b"k"], {})
        assert observed == (b"" if expires is not None and clock.now < expires else None)
