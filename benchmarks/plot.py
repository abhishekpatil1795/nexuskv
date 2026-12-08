"""Render measured benchmark results to portable PNG figures."""

import argparse
import json
import statistics
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def save(path: Path, title: str, xlabel: str, ylabel: str) -> None:
    plt.title(title)
    plt.xlabel(xlabel)
    plt.ylabel(ylabel)
    plt.grid(alpha=0.22)
    plt.tight_layout()
    plt.savefig(path, dpi=160)
    plt.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    groups = defaultdict(list)
    loads = []
    for file in sorted(args.input.glob("*.json")):
        data = json.loads(file.read_text())
        if not isinstance(data, dict) or "rows" not in data:
            continue
        for row in data["rows"]:
            key = (
                row["target"],
                row["durability"],
                row["workload"],
                row["payload_bytes"],
                row["pipeline"],
            )
            groups[key].append(row)
            loads.append(row)
    for key, filename, title, unit in [
        (
            "operations_per_second",
            "throughput",
            "Throughput by concurrency",
            "Successful operations / second",
        ),
        ("p95_ms", "latency", "Request latency by concurrency", "Median trial p95 (ms)"),
    ]:
        plt.figure(figsize=(9, 5))
        for (target, durability, workload, payload, pipeline), rows in groups.items():
            if workload != "mixed" or payload != 128 or pipeline != 1:
                continue
            clients = sorted({row["clients"] for row in rows if row[key] is not None})
            if clients:
                plt.plot(
                    clients,
                    [
                        statistics.median(
                            row[key] for row in rows if row["clients"] == n and row[key] is not None
                        )
                        for n in clients
                    ],
                    marker="o",
                    label=f"{target} · {durability}",
                )
        plt.xscale("log")
        plt.legend()
        save(args.output / f"{filename}.png", title, "Concurrent connections", unit)
    candidates = [
        r for r in loads if r["target"] == "cluster" and r["workload"] == "mixed" and r["telemetry"]
    ]
    if candidates:
        row = max(candidates, key=lambda r: r["clients"])
        telemetry = row["telemetry"]
        plt.plot(
            [p["seconds"] for p in telemetry], [p["replication_lag"] for p in telemetry], marker="o"
        )
        save(
            args.output / "replication-lag.png",
            "Sampled peak replication lag",
            "Seconds since measured phase",
            "Operations",
        )
    systems = json.loads((args.input / "systems.json").read_text())
    for field, filename, name, unit in [
        ("tracked_bytes", "memory", "Logical cache memory", "Tracked bytes"),
        (
            "moved_percent",
            "redistribution",
            "Key redistribution from one to two shards",
            "Keys moved (%)",
        ),
        ("migration_ms", "migration-duration", "Offline migration duration", "Milliseconds"),
    ]:
        plt.plot([r["keys"] for r in systems], [r[field] for r in systems], marker="o")
        save(args.output / f"{filename}.png", name, "Live keys", unit)
    for field, name in [("aof_recovery_ms", "AOF replay"), ("snapshot_recovery_ms", "Snapshot")]:
        plt.plot([r["keys"] for r in systems], [r[field] for r in systems], marker="o", label=name)
    plt.legend()
    save(args.output / "recovery.png", "Recovery time by key count", "Live keys", "Milliseconds")
    accuracy = json.loads((args.input / "accuracy.json").read_text())
    names = [r["algorithm"] for r in accuracy]
    allows = [r["false_allows_vs_log"] for r in accuracy]
    denies = [r["false_denials_vs_log"] for r in accuracy]
    plt.bar(names, allows, label="Allow vs exact deny")
    plt.bar(names, denies, bottom=allows, label="Deny vs exact allow")
    plt.legend()
    save(
        args.output / "accuracy.png",
        "Decision divergence on the same trace",
        "Algorithm",
        "Requests",
    )


if __name__ == "__main__":
    main()
