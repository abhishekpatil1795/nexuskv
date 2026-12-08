"""Start an isolated local cluster per durability mode, run load and preserve results."""

import argparse
import asyncio
import json
import os
import socket
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path

import httpx

PORTS = 8


def spare_ports() -> list[int]:
    with ExitStack() as stack:
        result = []
        for _ in range(PORTS):
            sock = stack.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            result.append(sock.getsockname()[1])
        return result


async def suite(args: argparse.Namespace, root: Path, fsync: str) -> None:
    *workers, http, tcp = spare_ports()
    nodes = {
        f"{role}{i}": workers[2 * (i - 1) + j]
        for i in (1, 2, 3)
        for j, role in enumerate(("p", "r"))
    }
    seed = root / "seed.json"
    seed.write_text(
        json.dumps(
            {
                "version": 1,
                "nodes": {node: f"http://127.0.0.1:{port}" for node, port in nodes.items()},
                "shards": [
                    dict(shard=f"s{i}", primary=f"p{i}", replica=f"r{i}") for i in (1, 2, 3)
                ],
            }
        )
    )
    env = os.environ | {"NEXUS_REQUIRE_AUTH": "0", "NEXUS_FSYNC": fsync, "NEXUS_REPLICA_ACK": "0"}
    services = []
    try:
        for name, port in [*nodes.items(), ("gateway", http)]:
            role = (
                ["gateway", "--tcp-port", str(tcp)]
                if name == "gateway"
                else ["worker", "--node", name]
            )
            with (root / f"{name}.log").open("wb") as log:
                services.append(
                    await asyncio.create_subprocess_exec(
                        sys.executable,
                        "-m",
                        "nexuskv.main",
                        "--state",
                        str(root / "state"),
                        *role,
                        "--http-port",
                        str(port),
                        "--membership",
                        str(seed),
                        env=env,
                        stdout=log,
                        stderr=log,
                    )
                )
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{http}", trust_env=False
        ) as client:
            async with asyncio.timeout(30):
                while True:
                    try:
                        status = (await client.get("/v1/cluster/status")).raise_for_status().json()
                        if all(
                            node.get("available")
                            and (node["primary"] or node.get("heartbeat_age_seconds") is not None)
                            for node in status["nodes"]
                        ):
                            break
                    except httpx.HTTPError:
                        pass
                    await asyncio.sleep(0.1)
        pids = [piece for process in services for piece in ("--pid", str(process.pid))]
        experiments: list[tuple[str, list[str]]] = [("main", [])]
        if args.extra and fsync == "always":
            for workload, size, pipeline in [
                ("read", 64, 1),
                ("write", 1024, 1),
                ("hot", 128, 1),
                ("ttl", 128, 1),
                ("mixed", 1024, 8),
                ("rate", 128, 1),
            ]:
                experiments.append(
                    (
                        f"{workload}-{size}-p{pipeline}",
                        [
                            "--workload",
                            workload,
                            "--payload",
                            str(size),
                            "--pipeline",
                            str(pipeline),
                            "--clients",
                            "10",
                            "100",
                        ],
                    )
                )
        for name, variant in experiments:
            suffix = "" if name == "main" else f"-{name}"
            command = await asyncio.create_subprocess_exec(
                sys.executable,
                str(Path(__file__).with_name("load.py")),
                "--label",
                "cluster",
                "--durability",
                fsync,
                "--port",
                str(tcp),
                "--http",
                f"http://127.0.0.1:{http}",
                "--out",
                str(args.out / f"cluster-{fsync}{suffix}"),
                "--seconds",
                str(args.seconds),
                "--warmup",
                str(args.warmup),
                "--trials",
                str(args.trials),
                "--keys",
                str(args.keys),
                "--clients",
                *map(str, args.clients),
                *pids,
                *variant,
                env=env,
            )
            if await command.wait():
                raise RuntimeError(f"benchmark failed for {fsync} {name}")
    finally:
        for process in services:
            if process.returncode is None:
                process.terminate()
        await asyncio.gather(*(process.wait() for process in services))


async def run(args: argparse.Namespace) -> None:
    for fsync in args.durability:
        with tempfile.TemporaryDirectory(prefix=f"nexus-{fsync}-") as temp:
            await suite(args, Path(temp), fsync)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument(
        "--durability",
        nargs="+",
        choices=["always", "second", "os"],
        default=["always", "second", "os"],
    )
    parser.add_argument("--clients", type=int, nargs="+", default=[1, 10, 100, 500, 1000])
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--keys", type=int, default=1000)
    parser.add_argument("--seconds", type=float, default=5)
    parser.add_argument("--warmup", type=float, default=2)
    parser.add_argument("--extra", action="store_true")
    asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    main()
