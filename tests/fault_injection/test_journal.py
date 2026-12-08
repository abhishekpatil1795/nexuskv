import asyncio
import io

import pytest

from nexuskv.core.shard import Shard
from nexuskv.persistence.journal import Corruption, Journal, record, records
from nexuskv.security import Principal

USER = Principal("tester")


def test_frames_and_corruption():
    first = record(2, 11, {"kv": []})
    second = record(2, 12, {"kv": []})
    assert list(records(io.BytesIO(first + second))) == [
        (2, 11, {"kv": []}),
        (2, 12, {"kv": []}),
    ]
    damaged = bytearray(first + second)
    damaged[70] ^= 1
    with pytest.raises(Corruption, match="checksum"):
        list(records(io.BytesIO(damaged), truncate_tail=True))


def test_truncated_tail_is_repaired(tmp_path):
    journal = Journal(tmp_path, 1)
    journal.append(1, 1, {"kv": [], "rate": []})
    tail = record(1, 2, {"kv": [["eA==", ["eQ==", None]]], "rate": []})
    with journal.log_path.open("ab") as stream:
        stream.write(tail[:-5])
    assert [offset for _, offset, _ in journal.recover()] == [0, 1]
    assert journal.repaired_bytes == len(tail) - 5
    journal.append(1, 2, {"kv": [], "rate": []})
    assert [offset for _, offset, _ in journal.recover()] == [0, 1, 2]


async def test_compaction_concurrent_with_writes_and_recovery(tmp_path, clock):
    journal = Journal(tmp_path, 1)
    shard = Shard(clock, {}, journal=journal)
    await shard.command([b"SET", b"ephemeral", b"yes", b"PX", b"100"], USER)
    await asyncio.gather(
        shard.snapshot(), *(shard.command([b"INCR", b"counter"], USER) for _ in range(35))
    )
    await shard.close()
    clock.advance(100)
    recovered = Shard(clock, {}, journal=Journal(tmp_path, 1))
    assert recovered.offset == 36
    assert await recovered.command([b"GET", b"ephemeral"], USER) is None
    assert await recovered.command([b"GET", b"counter"], USER) == b"35"


def test_interrupted_manifest_swap_keeps_previous_generation(tmp_path, monkeypatch):
    from nexuskv.persistence import journal as module

    journal = Journal(tmp_path, 1)
    journal.append(1, 1, {"kv": [], "rate": []})
    original = module.atomic_write

    def interrupt(path, content):
        if path.name == "CURRENT":
            raise OSError("interrupted")
        original(path, content)

    monkeypatch.setattr(module, "atomic_write", interrupt)
    with pytest.raises(OSError, match="interrupted"):
        journal.install(1, 2, {"kv": [], "rate": []})
    assert [offset for _, offset, _ in Journal(tmp_path, 1).recover()] == [0, 1]


async def test_disk_failure_fences_memory(tmp_path, clock, monkeypatch):
    from nexuskv.core.store import CommandError

    journal = Journal(tmp_path, 1)
    shard = Shard(clock, {}, journal=journal)

    def fail(*_args, **_kwargs):
        raise OSError("synthetic disk error")

    monkeypatch.setattr(journal, "append", fail)
    with pytest.raises(CommandError, match="ambiguous"):
        await shard.command([b"SET", b"a", b"one"], USER)
    with pytest.raises(CommandError, match="paused"):
        await shard.command([b"GET", b"a"], USER)
    recovered = Shard(clock, {}, journal=Journal(tmp_path, 1))
    assert await recovered.command([b"GET", b"a"], USER) is None


async def test_repaired_tail_keeps_rate_unavailable_across_restarts(tmp_path, clock):
    from nexuskv.core.store import CommandError
    from nexuskv.ratelimit.algorithms import Policy

    journal = Journal(tmp_path, 1)
    with journal.log_path.open("ab") as stream:
        stream.write(b"NXK")
    for _ in range(2):
        shard = Shard(clock, {"default": Policy("fixed", 1, 1000)}, journal=Journal(tmp_path, 1))
        with pytest.raises(CommandError, match="continuity"):
            await shard.command(
                [b"RATE_LIMIT", b"alice", b"default", b"1"],
                Principal("alice", frozenset({"default"})),
            )


async def test_strict_rate_append_forces_fsync_under_os_policy(tmp_path, clock, monkeypatch):
    from nexuskv.persistence import journal as module
    from nexuskv.ratelimit.algorithms import Policy

    journal = Journal(tmp_path, 1, "os")
    calls = []
    original = module.os.fsync

    def seen(fd):
        calls.append(fd)
        original(fd)

    monkeypatch.setattr(module.os, "fsync", seen)
    shard = Shard(clock, {"default": Policy("fixed", 2, 1000)}, journal=journal)
    actor = Principal("alice", frozenset({"default"}))
    await shard.command([b"SET", b"a", b"v"], actor)
    assert not calls
    await shard.command([b"RATE_LIMIT", b"alice", b"default", b"1"], actor)
    assert len(calls) == 1
