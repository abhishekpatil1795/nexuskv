from collections import Counter

from hypothesis import given
from hypothesis import strategies as st

from nexuskv.cluster import hashing
from nexuskv.cluster.hashing import Ring


@given(st.binary(max_size=2048))
def test_determinism_including_membership_order(key):
    assert Ring(["a", "b", "c"], 16).route(key) == Ring(["c", "a", "b"], 16).route(key)


def test_distribution_and_minimal_movement():
    old, new = Ring(["a", "b", "c"]), Ring(["a", "b", "c", "d"])
    keys = [str(i).encode() for i in range(10_000)]
    counts = Counter(new.route(key) for key in keys)
    assert all(1900 < count < 3100 for count in counts.values())
    moved = [key for key in keys if old.route(key) != new.route(key)]
    assert len(moved) == counts["d"]
    assert {new.route(key) for key in moved} == {"d"}
    assert len({new.route(b"hot:key") for _ in keys}) == 1


def test_collisions_are_deterministic(monkeypatch):
    monkeypatch.setattr(hashing, "digest", lambda _key: 0)
    first, second = Ring(["b", "a"], 2), Ring(["a", "b"], 2)
    assert first.points == second.points == [0, 1, 2, 3]
    assert first.owners == second.owners == ["a", "a", "b", "b"]
