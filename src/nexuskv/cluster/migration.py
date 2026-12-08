"""Offline generation staging and fencing-based maintenance."""

import copy
import os
import time
import uuid
from pathlib import Path

from nexuskv.config import Settings
from nexuskv.core.clock import SystemClock
from nexuskv.core.shard import Effect, Shard, decoded, effects
from nexuskv.core.store import Changes
from nexuskv.persistence.journal import Corruption, Journal, atomic_write, json_bytes, sync_dir
from nexuskv.ratelimit.engine import RateChanges

from .membership import Member, Membership, fence


def workload(shard: Shard, settings: Settings) -> None:
    if shard.store.used > settings.cache_budget or shard.limiter.used > settings.rate_budget:
        raise ValueError("replacement shard would exceed configured budgets")
    shard.validate_capacity()


def image_from(root: Path, cluster: Membership, node: str, settings: Settings) -> Shard:
    directory = cluster.directory(root, node)
    if not (directory / "CURRENT").is_file():
        raise Corruption(f"node {node} has no initialized journal")
    return load_shard(directory, cluster.member_for(node).epoch, settings)


def load_shard(directory: Path, epoch: int, settings: Settings, *, primary: bool = True) -> Shard:
    return Shard(
        SystemClock(),
        settings.policies,
        epoch=epoch,
        primary=primary,
        journal=Journal(directory, epoch, settings.fsync),
        budget=settings.cache_budget,
        rate_budget=settings.rate_budget,
        eviction=settings.eviction,
        max_key=settings.max_key,
        max_value=settings.max_value,
    )


def stage(
    root: Path,
    membership_file: Path,
    new: Membership,
    images: dict[str, Effect],
    settings: Settings,
) -> None:
    """Commit only after every primary and replica image is durable and read back."""
    parent = root / "data"
    parent.mkdir(mode=0o700, exist_ok=True)
    stage_dir = parent / f".stage-{uuid.uuid4().hex}"
    stage_dir.mkdir(mode=0o700)
    for shard, member in new.members.items():
        image = images[shard]
        expected_kv, expected_rate = decoded(image)
        for node in (member.primary, member.replica):
            if not node:
                continue
            directory = stage_dir / node
            journal = Journal(directory, member.epoch)
            journal.install(member.epoch, 0, image)
            loaded = load_shard(directory, member.epoch, settings, primary=False)
            workload(loaded, settings)
            if decoded(loaded.image()) != (expected_kv, expected_rate):
                raise Corruption(f"staged data validation failed for {node}")
    sync_dir(stage_dir)
    committed_data = parent / f"v{new.version}"
    if committed_data.exists():
        # An earlier crash between directory rename and config swap left an orphan.
        os.replace(committed_data, parent / f".orphan-{uuid.uuid4().hex}")
    os.replace(stage_dir, committed_data)
    sync_dir(parent)
    atomic_write(membership_file, json_bytes(new.content) + b"\n")


def utc_ms() -> int:
    return time.time_ns() // 1_000_000


def block_time(root: Path, cluster: Membership, member: Member) -> int:
    marker = cluster.directory(root, member.primary) / "RATE_UNCERTAIN"
    if marker.exists():
        return max(member.rate_blocked_since, marker.stat().st_mtime_ns // 1_000_000)
    if member.rate_blocked:
        return member.rate_blocked_since or utc_ms()
    return 0


def reconfigure(root: Path, candidate: Path, settings: Settings) -> dict[str, int | float]:
    start = time.monotonic()
    with fence(root / "cluster.lock", exclusive=True):
        path = root / "membership.json"
        old = Membership.read(path)
        proposed = Membership.read(candidate)
        if proposed.version != old.version + 1:
            raise ValueError("replacement membership must advance the version by one")
        content = copy.deepcopy(proposed.content)
        term = max(member.epoch for member in old.members.values()) + 1
        blocked_since = max(block_time(root, old, member) for member in old.members.values())
        for row in content["shards"]:
            row.update(
                epoch=term, rate_blocked=bool(blocked_since), rate_blocked_since=blocked_since
            )
        new = Membership(content)
        new_kv: dict[str, Changes] = {shard: {} for shard in new.order}
        new_rate: dict[str, RateChanges] = {shard: {} for shard in new.order}
        moved = total = 0
        for shard, member in old.members.items():
            current = image_from(root, old, member.primary, settings)
            if current.repaired_bytes:
                raise Corruption(
                    "migration refused after repaired source tail; inspect recovery first"
                )
            kv, rates = decoded(current.image())
            for key, entry in kv.items():
                owner = new.ring.route(key)
                if old.ring.route(key) != shard or key in new_kv[owner]:
                    raise Corruption("unexpected or duplicate source key ownership")
                new_kv[owner][key] = entry
                total += 1
                moved += owner != shard
            for rate_key, state in rates.items():
                owner = new.ring.route(rate_key.encode())
                if old.ring.route(rate_key.encode()) != shard or rate_key in new_rate[owner]:
                    raise Corruption("unexpected or duplicate rate state ownership")
                new_rate[owner][rate_key] = state
        stage(
            root,
            path,
            new,
            {shard: effects(new_kv[shard], new_rate[shard]) for shard in new.order},
            settings,
        )
        result = {"moved": moved, "keys": total, "seconds": time.monotonic() - start}
        atomic_write(root / "migration-metrics.json", json_bytes(result))
        return result


def promote(
    root: Path, shard: str, settings: Settings, *, replica_only: bool = False
) -> dict[str, int | bool]:
    with fence(root / "cluster.lock", exclusive=True):
        path = root / "membership.json"
        old = Membership.read(path)
        target = old.members[shard]
        if not target.replica:
            raise ValueError("selected shard has no replica")
        old_target = target.primary
        content = copy.deepcopy(old.content)
        content["version"] = old.version + 1
        images = {}
        blocked_since = block_time(root, old, target)
        for name, member in old.members.items():
            if name == shard and replica_only:
                source = image_from(root, old, member.replica, settings)
                blocked_since = utc_ms()
            else:
                source = image_from(root, old, member.primary, settings)
                if source.repaired_bytes:
                    raise Corruption(
                        "primary continuity uncertain; inspect recovery or use replica-only mode"
                    )
            images[name] = source.image()
        for row in content["shards"]:
            if row["shard"] != shard:
                member_before = old.members[row["shard"]]
                since = block_time(root, old, member_before)
                row.update(
                    epoch=member_before.epoch + 1,
                    rate_blocked=bool(since),
                    rate_blocked_since=since,
                )
            if row["shard"] == shard:
                row.update(
                    primary=target.replica,
                    replica=old_target,
                    epoch=target.epoch + 1,
                    rate_blocked=bool(blocked_since),
                    rate_blocked_since=blocked_since,
                )
        new = Membership(content)
        stage(root, path, new, images, settings)
        return {
            "version": new.version,
            "epoch": new.members[shard].epoch,
            "rate_blocked": bool(blocked_since),
        }


# Twice the largest supported window, plus dedup retention and a skew margin.
SAFE_RESET_MS = 2 * 86_400_000 + 35_000


def resume_rate(root: Path, shard: str, settings: Settings) -> dict[str, int | bool]:
    with fence(root / "cluster.lock", exclusive=True):
        path = root / "membership.json"
        old = Membership.read(path)
        target = old.members[shard]
        since = block_time(root, old, target)
        if not since or utc_ms() - since < SAFE_RESET_MS:
            raise ValueError("conservative quota reset interval has not elapsed")
        content = copy.deepcopy(old.content)
        content["version"] = old.version + 1
        images = {}
        for name, member in old.members.items():
            source = image_from(root, old, member.primary, settings)
            images[name] = source.image()
            if name == shard:
                images[name]["rate"] = []
        for row in content["shards"]:
            if row["shard"] == shard:
                row.update(epoch=target.epoch + 1, rate_blocked=False, rate_blocked_since=0)
            else:
                member_before = old.members[row["shard"]]
                since_other = block_time(root, old, member_before)
                row.update(
                    epoch=member_before.epoch + 1,
                    rate_blocked=bool(since_other),
                    rate_blocked_since=since_other,
                )
        new = Membership(content)
        stage(root, path, new, images, settings)
        return {"version": new.version, "epoch": new.members[shard].epoch, "rate_blocked": False}
