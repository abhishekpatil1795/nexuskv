"""Run a standalone server, cluster gateway, worker, or fenced maintenance."""

import argparse
import asyncio
import logging
import os
import secrets
import ssl
from contextlib import ExitStack
from pathlib import Path
from typing import Any

import uvicorn

from .api import BoundedBody, api
from .cluster.membership import Member, Membership, fence
from .cluster.migration import promote, reconfigure, resume_rate
from .cluster.router import RPC, Router
from .cluster.worker import follow, maintenance, worker_app
from .config import Settings
from .core.clock import SystemClock
from .core.shard import Shard
from .persistence.journal import Corruption, Journal, atomic_write, durable_directory, json_bytes
from .security import Security
from .tcp import TCPServer

log = logging.getLogger(__name__)


def initialize(root: Path, seed: Path | None) -> tuple[Membership, str]:
    path, secret_file = root / "membership.json", root / "internal-token"
    with fence(root / "initialize.lock", exclusive=True, blocking=True):
        if not path.exists():
            if seed is None:
                raise ValueError("initial cluster startup requires --membership")
            membership = Membership.read(seed)
            if (root / "data").exists():
                raise ValueError("existing cluster data without a membership manifest")
            atomic_write(path, json_bytes(membership.content) + b"\n")
        secret = os.getenv("NEXUS_INTERNAL_TOKEN")
        if secret is None:
            if not secret_file.exists():
                atomic_write(secret_file, secrets.token_urlsafe(48).encode())
            secret = secret_file.read_text().strip()
        if len(secret) < 32 or not secret.isascii() or any(char.isspace() for char in secret):
            raise ValueError("internal credential must have at least 32 ASCII non-space characters")
        return Membership.read(path), secret


def create_shard(
    directory: Path,
    settings: Settings,
    member: Member | None = None,
    *,
    primary: bool = True,
    marker: Path | None = None,
    require_existing: bool = False,
) -> Shard:
    epoch = member.epoch if member else 1
    if ((marker is not None and marker.exists()) or require_existing) and not (
        directory / "CURRENT"
    ).is_file():
        raise Corruption("an initialized node is missing its journal")
    journal = Journal(directory, epoch, settings.fsync)
    if marker is not None and not marker.exists():
        durable_directory(marker.parent)
        atomic_write(marker, b"initialized\n")
    return Shard(
        SystemClock(),
        settings.policies,
        epoch=epoch,
        primary=primary,
        journal=journal,
        budget=settings.cache_budget,
        rate_budget=settings.rate_budget,
        eviction=settings.eviction,
        max_key=settings.max_key,
        max_value=settings.max_value,
        require_ack=settings.require_ack,
        rate_blocked=member.rate_blocked if member else False,
    )


def background(task: asyncio.Task[None], shard: Shard) -> None:
    if not task.cancelled() and (exc := task.exception()):
        shard.fault = True
        log.error("background_worker_stopped task=%s", task.get_name(), exc_info=exc)


async def serve(args: argparse.Namespace, settings: Settings) -> None:
    root: Path = args.state
    durable_directory(root)
    rpc = None
    shard = None
    tcp = None
    tasks: list[asyncio.Task[None]] = []
    workers = args.mode != "standalone"
    try:
        with ExitStack() as locks:
            if workers:
                locks.enter_context(fence(root / "cluster.lock", exclusive=False))
                cluster, secret = initialize(root, args.membership)
                rpc = RPC(secret)
            if args.mode == "worker":
                member = cluster.member_for(args.node)
                directory = cluster.directory(root, args.node)
                locks.enter_context(fence(directory / "node.lock", exclusive=True))
                if settings.require_ack and not member.replica:
                    raise ValueError("acknowledgement mode requires a replica")
                shard = create_shard(
                    directory,
                    settings,
                    member,
                    primary=args.node == member.primary,
                    marker=root / "initialized" / args.node,
                    require_existing=cluster.version > 1,
                )
                app = worker_app(shard, cluster, args.node, member, settings, secret)
                app.add_middleware(BoundedBody, limit=3 << 20)
                if not shard.primary:
                    assert rpc
                    tasks.append(
                        asyncio.create_task(follow(shard, cluster, member, rpc), name="replication")
                    )
            if args.mode in {"standalone", "gateway"}:
                security = Security.from_env()
                if args.mode == "standalone":
                    if settings.require_ack:
                        raise ValueError("standalone cannot require replica acknowledgements")
                    locks.enter_context(fence(root / "standalone.lock", exclusive=True))
                    shard = create_shard(
                        root / "local", settings, marker=root / "initialized-local"
                    )
                    router = Router(settings, local=shard)
                else:
                    router = Router(settings, membership=cluster, rpc=rpc)

                async def snapshot() -> None:
                    if shard is not None:
                        await shard.snapshot()
                    else:
                        assert rpc
                        await asyncio.gather(
                            *(
                                rpc.post(
                                    cluster.nodes[node],
                                    "/internal/snapshot",
                                    {
                                        "version": cluster.version,
                                        "epoch": cluster.member_for(node).epoch,
                                    },
                                )
                                for node in cluster.nodes
                            )
                        )

                tcp = TCPServer(
                    router.execute,
                    security,
                    clients=args.clients,
                    max_bulk=max(settings.max_value, settings.max_key),
                )
                tls = None
                if args.tls_cert:
                    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
                    tls.minimum_version = ssl.TLSVersion.TLSv1_2
                    tls.load_cert_chain(args.tls_cert, args.tls_key)
                await tcp.start(args.host, args.tcp_port, tls)
                app = api(
                    router,
                    security,
                    snapshots=snapshot,
                    connections=lambda: len(tcp.tasks) if tcp else 0,
                    migration_stats=root / "migration-metrics.json",
                )
            if shard is not None:
                tasks.append(
                    asyncio.create_task(
                        maintenance(shard, settings.snapshot_seconds), name="maintenance"
                    )
                )
                active = shard
                for task in tasks:
                    task.add_done_callback(lambda done: background(done, active))
                log.info(
                    "shard_recovered node=%s epoch=%s offset=%s repaired_bytes=%s seconds=%.6f",
                    args.node,
                    shard.epoch,
                    shard.offset,
                    shard.repaired_bytes,
                    shard.recovery_seconds,
                )

            server = uvicorn.Server(
                uvicorn.Config(
                    app,
                    host=args.host,
                    port=args.http_port,
                    access_log=False,
                    timeout_graceful_shutdown=8,
                    timeout_keep_alive=5,
                    limit_concurrency=args.clients,
                    ssl_certfile=args.tls_cert,
                    ssl_keyfile=args.tls_key,
                )
            )

            # Keep process fences held until every queued write and flush finishes.
            async def cleanup() -> None:
                if tcp is not None:
                    await tcp.close()
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                try:
                    if shard is not None:
                        await shard.close()
                finally:
                    if rpc is not None:
                        await rpc.close()

            try:
                await server.serve()
            finally:
                await cleanup()
    except BaseException:
        if rpc is not None:
            await rpc.close()
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, default=Path("var/nexuskv"))
    parser.add_argument("--settings", type=Path)
    commands = parser.add_subparsers(dest="mode", required=True)
    for mode in ("standalone", "gateway", "worker"):
        service = commands.add_parser(mode)
        service.add_argument("--host", default="127.0.0.1")
        service.add_argument("--http-port", type=int, default=8090 if mode == "worker" else 3000)
        service.add_argument("--tcp-port", type=int, default=6380)
        service.add_argument("--clients", type=int, default=1200)
        service.add_argument("--membership", type=Path)
        service.add_argument("--node", default=mode, required=mode == "worker")
        service.add_argument("--tls-cert")
        service.add_argument("--tls-key")
    migrate = commands.add_parser("migrate")
    migrate.add_argument("candidate", type=Path)
    failover = commands.add_parser("promote")
    failover.add_argument("shard")
    failover.add_argument("--replica-only", action="store_true")
    resume = commands.add_parser("resume-rate")
    resume.add_argument("shard")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    settings = Settings.read(args.settings)
    result: dict[str, Any]
    if args.mode == "migrate":
        result = reconfigure(args.state, args.candidate, settings)
    elif args.mode == "resume-rate":
        result = resume_rate(args.state, args.shard, settings)
    elif args.mode == "promote":
        result = promote(args.state, args.shard, settings, replica_only=args.replica_only)
    else:
        if bool(args.tls_cert) != bool(args.tls_key):
            parser.error("provide both TLS certificate and key")
        asyncio.run(serve(args, settings))
        return
    print(json_bytes(result).decode())


if __name__ == "__main__":
    main()
