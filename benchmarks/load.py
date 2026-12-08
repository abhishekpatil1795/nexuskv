"""Closed-loop RESP benchmark with repeatable workloads and JSON/CSV output."""

import argparse
import asyncio
import csv
import json
import math
import os
import platform
import random
import time
from collections import Counter
from contextlib import suppress
from pathlib import Path
from typing import Any

import httpx
import psutil

from nexuskv.protocol.resp import ProtocolError, Reader, RemoteError, encode


def percentile(samples: list[float], share: float) -> float | None:
    return samples[max(0, math.ceil(share * len(samples)) - 1)] if samples else None


def request(args: argparse.Namespace, randomizer: random.Random, payload: bytes) -> list[bytes]:
    choice = (
        0
        if args.workload == "hot" and randomizer.random() < 0.95
        else randomizer.randrange(args.keys)
    )
    key = f"bench:{args.payload}:{choice}".encode()
    if args.workload == "rate":
        return [b"RATE_LIMIT", args.identity.encode(), args.policy.encode(), b"1"]
    fraction = {"read": 0.05, "write": 0.95, "mixed": 0.5, "hot": 0.5, "ttl": 0.75}[args.workload]
    if randomizer.random() >= fraction:
        return [b"GET", key]
    command = [b"SET", key, payload]
    return command + [b"PX", b"750"] if args.workload == "ttl" else command


async def connection(args: argparse.Namespace) -> tuple[Reader, asyncio.StreamWriter]:
    incoming, writer = await asyncio.wait_for(asyncio.open_connection(args.host, args.port), 8)
    reader = Reader(incoming)
    if args.token:
        try:
            writer.write(encode([b"AUTH", args.token.encode()]))
            await writer.drain()
            await asyncio.wait_for(reader.response(), 8)
        except BaseException:
            writer.close()
            raise
    return reader, writer


async def seed(args: argparse.Namespace, payload: bytes) -> None:
    if args.workload == "rate":
        return
    reader, writer = await connection(args)
    try:
        for index in range(args.keys):
            writer.write(encode([b"SET", f"bench:{args.payload}:{index}".encode(), payload]))
            await writer.drain()
            await asyncio.wait_for(reader.response(), 8)
    finally:
        writer.close()
        await writer.wait_closed()


async def trial(args: argparse.Namespace, n: int, number: int, payload: bytes) -> dict[str, Any]:
    samples: list[float] = []
    failures: Counter[str] = Counter()
    decisions: Counter[str] = Counter()
    telemetry: list[dict[str, Any]] = []
    processes = [psutil.Process(pid) for pid in args.pid]
    gate = asyncio.Event()
    ready = asyncio.Queue[None]()
    start = until = 0.0
    started = 0
    peak_rss = 0

    async def worker(index: int) -> None:
        rng = random.Random(args.seed + index)
        try:
            reader, writer = await connection(args)
        except (OSError, TimeoutError, RemoteError, ProtocolError, asyncio.IncompleteReadError):
            failures["connect"] += 1
            ready.put_nowait(None)
            return
        ready.put_nowait(None)
        await gate.wait()
        try:
            while time.perf_counter() < until:
                batch = [request(args, rng, payload) for _ in range(args.pipeline)]
                sent = time.perf_counter()
                measured = sent >= start
                if measured:
                    nonlocal started
                    started += len(batch)
                pending = len(batch)
                try:
                    async with asyncio.timeout(8):
                        writer.write(b"".join(encode(parts) for parts in batch))
                        await writer.drain()
                        for _ in batch:
                            try:
                                response = await reader.response()
                            except RemoteError as exc:
                                if measured:
                                    failures[exc.code] += 1
                            else:
                                if measured:
                                    if args.workload == "rate" and isinstance(response, list):
                                        decisions["allowed" if response[0] else "denied"] += 1
                                    samples.append((time.perf_counter() - sent) * 1000)
                            pending -= 1
                except (OSError, TimeoutError, ProtocolError, asyncio.IncompleteReadError):
                    if measured:
                        failures["transport_after_send"] += pending
                    return
        finally:
            writer.close()
            with suppress(OSError, TimeoutError):
                await asyncio.wait_for(writer.wait_closed(), 2)

    async def poll() -> None:
        nonlocal peak_rss
        async with httpx.AsyncClient(timeout=2, trust_env=False) as http:
            while time.perf_counter() < until:
                try:
                    rss = sum(proc.memory_info().rss for proc in processes)
                    peak_rss = max(peak_rss, rss)
                    if args.http:
                        res = await http.get(
                            args.http.rstrip("/") + "/v1/stats",
                            headers={"Authorization": f"Bearer {args.token}"} if args.token else {},
                        )
                        res.raise_for_status()
                        nodes = res.json()["nodes"]
                        telemetry.append(
                            {
                                "seconds": time.perf_counter() - start,
                                "rss_bytes": rss if processes else None,
                                "replication_lag": max(
                                    (node.get("replication_lag", 0) for node in nodes), default=0
                                ),
                                "key_count": sum(
                                    node.get("keys", 0) for node in nodes if node["primary"]
                                ),
                            }
                        )
                except (httpx.HTTPError, psutil.Error):
                    failures["telemetry"] += 1
                await asyncio.sleep(0.2)

    workers = [asyncio.create_task(worker(i)) for i in range(n)]
    for _ in workers:
        await ready.get()
    baseline = [(p, p.cpu_times()) for p in processes]
    generator_cpu = time.process_time()
    opened = time.perf_counter()
    start = opened + args.warmup
    until = start + args.seconds
    gate.set()
    monitor = asyncio.create_task(poll())
    await asyncio.gather(*workers)
    stop = max(until, time.perf_counter())
    await monitor
    elapsed = stop - start
    samples.sort()
    cpu = 0.0
    for process, begin in baseline:
        end = process.cpu_times()
        cpu += end.user + end.system - begin.user - begin.system
    error_count = sum(
        count for kind, count in failures.items() if kind not in {"connect", "telemetry"}
    )
    return {
        "target": args.label,
        "durability": args.durability,
        "workload": args.workload,
        "payload_bytes": args.payload,
        "clients": n,
        "pipeline": args.pipeline,
        "trial": number,
        "wall_seconds": elapsed,
        "warmup_seconds": args.warmup,
        "successes": len(samples),
        "attempted": started,
        "operations_per_second": len(samples) / elapsed,
        "p50_ms": percentile(samples, 0.50),
        "p95_ms": percentile(samples, 0.95),
        "p99_ms": percentile(samples, 0.99),
        "max_ms": samples[-1] if samples else None,
        "errors": error_count,
        "error_rate": error_count / max(started, 1),
        "connection_errors": failures["connect"],
        "telemetry_errors": failures["telemetry"],
        "rate_allowed": decisions["allowed"],
        "rate_denied": decisions["denied"],
        "server_cpu_percent_one_core": 100 * cpu / (stop - opened) if processes else None,
        "load_generator_cpu_percent_one_core": 100
        * (time.process_time() - generator_cpu)
        / (stop - opened),
        "peak_server_rss_bytes": peak_rss if processes else None,
        "max_replication_lag": max((point["replication_lag"] for point in telemetry), default=None),
        "telemetry": telemetry,
        "error_kinds": dict(failures),
    }


async def run(args: argparse.Namespace) -> None:
    payload = random.Random(args.seed).randbytes(args.payload)
    await seed(args, payload)
    rows = []
    for n in args.clients:
        for number in range(1, args.trials + 1):
            result = await trial(args, n, number, payload)
            print(
                f"{args.label} {args.workload} {n=} trial={number} "
                f"ops/s={result['operations_per_second']:.1f} errors={result['errors']}",
                flush=True,
            )
            rows.append(result)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    metadata = {
        "python": platform.python_version(),
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
        "seed": args.seed,
        "keys": args.keys,
    }
    args.out.with_suffix(".json").write_text(
        json.dumps({"environment": metadata, "rows": rows}, indent=2) + "\n"
    )
    fields = [key for key in rows[0] if key not in {"telemetry", "error_kinds"}]
    with args.out.with_suffix(".csv").open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6380)
    parser.add_argument("--http")
    parser.add_argument("--token", default=os.getenv("NEXUS_CLIENT_TOKEN", ""))
    parser.add_argument("--identity", default="anonymous")
    parser.add_argument("--policy", default="default")
    parser.add_argument("--label", default="standalone")
    parser.add_argument("--durability", choices=["always", "second", "os"], default="always")
    parser.add_argument(
        "--workload", choices=["read", "write", "mixed", "hot", "ttl", "rate"], default="mixed"
    )
    parser.add_argument("--clients", type=int, nargs="+", default=[1, 10, 100, 500, 1000])
    parser.add_argument("--payload", type=int, default=128)
    parser.add_argument("--pipeline", type=int, default=1)
    parser.add_argument("--keys", type=int, default=1000)
    parser.add_argument("--seconds", type=float, default=5)
    parser.add_argument("--warmup", type=float, default=2)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--seed", type=int, default=37)
    parser.add_argument("--pid", type=int, action="append", default=[])
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if min(args.clients) < 1 or not 1 <= args.pipeline <= 64 or not 1 <= args.payload <= 1 << 20:
        parser.error("invalid concurrency, pipeline depth or payload size")
    if min(args.seconds, args.keys, args.trials) <= 0 or args.warmup < 0:
        parser.error("invalid duration, key count or trial count")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
