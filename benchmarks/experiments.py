"""Deterministic accuracy trace and measured local recovery and migration costs."""

import argparse
import asyncio
import csv
import json
import random
import tempfile
import time
from pathlib import Path

from nexuskv.cluster.membership import Membership
from nexuskv.cluster.migration import load_shard, reconfigure
from nexuskv.config import Settings
from nexuskv.ratelimit.algorithms import Policy, consume
from nexuskv.security import Principal


def accuracy() -> list[dict]:
    rng = random.Random(103)
    policies = {
        name: Policy(name, 20, 1000, 20)
        for name in ("fixed", "sliding_counter", "sliding_log", "token_bucket")
    }
    state: dict[str, dict] = {name: {} for name in policies}
    deviations = {name: [0, 0, 0] for name in policies}
    accepted: list[tuple[int, int]] = []
    now = 0
    for _ in range(5000):
        now += rng.choice([1, 2, 5, 20, 80, 180])
        cost = rng.randrange(1, 6)
        accepted = [(stamp, units) for stamp, units in accepted if stamp > now - 1000]
        oracle = sum(units for _, units in accepted) + cost <= 20
        if oracle:
            accepted.append((now, cost))
        for name, policy in policies.items():
            decision, state[name], _ = consume(policy, state[name], now, cost)
            deviations[name][0] += int(decision.allowed and not oracle)
            deviations[name][1] += int(oracle and not decision.allowed)
            deviations[name][2] += int(decision.allowed)
    return [
        {
            "algorithm": name,
            "false_allows_vs_log": values[0],
            "false_denials_vs_log": values[1],
            "allowed": values[2],
            "requests": 5000,
        }
        for name, values in deviations.items()
    ]


async def systems(root: Path) -> list[dict]:
    rows = []
    user = Principal("bench")
    config = Settings(fsync="os")
    for size in [250, 1000, 4000]:
        folder = root / str(size)
        folder.mkdir()
        content = {
            "version": 1,
            "nodes": {"p": "http://p"},
            "shards": [{"shard": "s1", "primary": "p", "replica": ""}],
        }
        (folder / "membership.json").write_text(json.dumps(content))
        cluster = Membership(content)
        location = cluster.directory(folder, "p")
        shard = load_shard(location, 1, config)
        for i in range(size):
            await shard.command([b"SET", f"key-{i}".encode(), b"v" * 128], user)
        await shard.close()
        start = time.perf_counter()
        restored = load_shard(location, 1, config)
        replay_ms = (time.perf_counter() - start) * 1000
        await restored.snapshot()
        start = time.perf_counter()
        loaded = load_shard(location, 1, config)
        snapshot_ms = (time.perf_counter() - start) * 1000
        content["version"] = 2
        content["nodes"]["q"] = "http://q"
        content["shards"].append({"shard": "s2", "primary": "q", "replica": ""})
        desired = folder / "desired.json"
        desired.write_text(json.dumps(content))
        result = reconfigure(folder, desired, config)
        assert len(loaded.store.data) == result["keys"] == size
        rows.append(
            {
                "keys": size,
                "tracked_bytes": loaded.store.used,
                "aof_recovery_ms": replay_ms,
                "snapshot_recovery_ms": snapshot_ms,
                "moved_keys": result["moved"],
                "moved_percent": result["moved"] / size * 100,
                "migration_ms": result["seconds"] * 1000,
            }
        )
    return rows


def save(root: Path, name: str, rows: list[dict]) -> None:
    (root / f"{name}.json").write_text(json.dumps(rows, indent=2) + "\n")
    with (root / f"{name}.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    save(args.out, "accuracy", accuracy())
    with tempfile.TemporaryDirectory(prefix="nexus-experiments-") as scratch:
        save(args.out, "systems", asyncio.run(systems(Path(scratch))))


if __name__ == "__main__":
    main()
