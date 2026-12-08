import json

import pytest

from nexuskv.cluster import migration
from nexuskv.cluster.membership import Membership, fence
from nexuskv.config import Settings
from nexuskv.core.shard import Shard
from nexuskv.core.store import CommandError
from nexuskv.security import Principal

USER = Principal("alice", frozenset({"default"}))


async def initial(root):
    cfg = Settings()
    content = {
        "version": 1,
        "nodes": {"p": "http://p", "r": "http://r"},
        "shards": [{"shard": "s1", "primary": "p", "replica": "r"}],
    }
    (root / "membership.json").write_text(json.dumps(content))
    old = Membership(content)
    primary = migration.load_shard(old.directory(root, "p"), 1, cfg)
    for i in range(75):
        await primary.command([b"SET", f"key-{i}".encode(), b"v", b"PX", b"60000"], USER)
    first = await primary.command([b"RATE_LIMIT", b"alice", b"default", b"1", b"req"], USER)
    replica = migration.load_shard(old.directory(root, "r"), 1, cfg, primary=False)
    await replica.receive(await primary.pull(0, True))
    await primary.close()
    await replica.close()
    return content, primary.image(), first


async def test_controlled_migration_preserves_keys_ttls_and_dedup(tmp_path, monkeypatch):
    cfg = Settings()
    content, before, _ = await initial(tmp_path)
    content["version"] = 2
    content["nodes"]["q"] = "http://q"
    content["shards"].append({"shard": "s2", "primary": "q", "replica": ""})
    desired = tmp_path / "desired.json"
    desired.write_text(json.dumps(content))
    atomic = migration.atomic_write

    def interrupt(path, content):
        if path.name == "membership.json":
            raise OSError("interrupted")
        atomic(path, content)

    with monkeypatch.context() as patch:
        patch.setattr(migration, "atomic_write", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            migration.reconfigure(tmp_path, desired, cfg)
    assert Membership.read(tmp_path / "membership.json").version == 1
    result = migration.reconfigure(tmp_path, desired, cfg)
    assert result["keys"] == 75 and 0 < result["moved"] < 75
    new = Membership.read(tmp_path / "membership.json")
    restored = [migration.image_from(tmp_path, new, node, cfg) for node in ("p", "q")]
    assert all(shard.epoch == 2 for shard in restored)
    assert sorted(before["kv"]) == sorted(row for shard in restored for row in shard.image()["kv"])
    assert before["rate"] == [row for shard in restored for row in shard.image()["rate"]]


async def test_fencing_refusal_and_replica_only_promotion_fail_closed(tmp_path):
    cfg = Settings()
    await initial(tmp_path)
    with fence(tmp_path / "cluster.lock", exclusive=False):
        with pytest.raises(RuntimeError, match="running participant"):
            migration.promote(tmp_path, "s1", cfg, replica_only=True)
    status = migration.promote(tmp_path, "s1", cfg, replica_only=True)
    assert status == {"version": 2, "epoch": 2, "rate_blocked": True}
    cluster = Membership.read(tmp_path / "membership.json")
    row = cluster.members["s1"]
    assert row.primary == "r" and row.replica == "p"
    source = migration.load_shard(cluster.directory(tmp_path, "r"), row.epoch, cfg)
    shard = Shard(
        source.clock, cfg.policies, rate_blocked=row.rate_blocked, journal=source.journal, epoch=2
    )
    assert await shard.command([b"GET", b"key-1"], USER) == b"v"
    with pytest.raises(CommandError, match="continuity"):
        await shard.command([b"RATE_LIMIT", b"alice", b"default", b"1"], USER)


async def test_conservative_reset_requires_elapsed_horizon(tmp_path, monkeypatch):
    cfg = Settings()
    await initial(tmp_path)
    migration.promote(tmp_path, "s1", cfg, replica_only=True)
    with pytest.raises(ValueError, match="interval"):
        migration.resume_rate(tmp_path, "s1", cfg)
    start = migration.utc_ms()
    monkeypatch.setattr(migration, "utc_ms", lambda: start + migration.SAFE_RESET_MS + 100)
    result = migration.resume_rate(tmp_path, "s1", cfg)
    assert result == {"version": 3, "epoch": 3, "rate_blocked": False}
    cluster = Membership.read(tmp_path / "membership.json")
    shard = migration.image_from(tmp_path, cluster, "r", cfg)
    assert not shard.limiter.states
    assert b"key-1" in shard.store.data
