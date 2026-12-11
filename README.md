# NexusKV

NexusKV is a Python 3.12+ distributed in-memory key-value store and authoritative rate limiter. It brings storage, networking, durability and failure trade-offs together in one executable project.

A service that shares cached objects or request quotas across API instances needs a single authority for each key. NexusKV uses consistent hashing to route operations, serializes mutations per shard, and replicates their resolved effects. HTTP and RESP clients share the same command path.

```mermaid
flowchart LR
    SDK["CLI / Python SDK"] --> TCP["Async RESP2 listener"]
    HTTP["HTTP clients / dashboard"] --> API["FastAPI"]
    TCP --> R["Auth and versioned routing"]
    API --> R
    R --> A["Primary A"]
    R --> B["Primary B"]
    R --> C["Primary C"]
    A --> J["AOF and snapshots"]
    A --> RA["Replica A"]
    B --> RB["Replica B"]
    C --> RC["Replica C"]
    API --> Prometheus --> Grafana
```

## Live demo

Try SET, GET, DEL, key expiration, and all four quota policies in the [NexusKV playground](https://abhishekpatil1795.github.io/nexuskv/). It runs the same Python storage, routing, and rate-limit modules in your browser. Data stays in the current session. The Docker quick start below runs the networked cluster with replication and persistence.

## Quick start

Use Linux and Docker with Compose v2.

```sh
docker compose up --build -d --wait
docker compose ps
curl -fsS http://127.0.0.1:3000/health/ready
```

The default deployment starts three primaries, three replicas, a gateway, Prometheus and Grafana. On the Docker host, open the console at `http://127.0.0.1:3000/`, OpenAPI at `http://127.0.0.1:3000/docs`, Prometheus on port 9090 and Grafana on port 3001. RESP listens on port 6380. The anonymous configuration is intended for a loopback-only demo.

For a single container:

```sh
docker compose -f compose.single.yml up --build -d --wait
```

For local development from source:

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[dev,bench]'
NEXUS_REQUIRE_AUTH=0 nexuskv --state ./var/local standalone
```

### RESP commands and Python SDK

```sh
nexuskv-cli PING
nexuskv-cli SET counter 41 EX 60
nexuskv-cli INCR counter
nexuskv-cli PTTL counter
nexuskv-cli RATE_LIMIT anonymous default 1 req-001
nexuskv-cli
```

```python
import asyncio
from nexuskv.client import Client

async def main():
    async with Client(port=6380) as client:
        await client.execute("SET", b"binary\x00key", b"\x00\xff", "PX", 60000)
        assert await client.execute("GET", b"binary\x00key") == b"\x00\xff"

asyncio.run(main())
```

Use `NEXUS_CLIENT_TOKEN` for authenticated CLI requests or pass `token=` to the SDK. One SDK client keeps a persistent connection and serializes its own callers. `ConnectionFailure` indicates the protected command was never sent. `AmbiguousOutcome` indicates a sent command may have committed. The SDK performs no automatic replay.

### REST

```sh
curl -fsS -X PUT http://127.0.0.1:3000/v1/kv/hello \
  -H 'Content-Type: application/json' -d '{"value_b64":"d29ybGQ=","ttl_ms":60000}'
curl -fsS http://127.0.0.1:3000/v1/kv/hello
curl -sS -i http://127.0.0.1:3000/v1/ratelimit/check \
  -H 'Content-Type: application/json' \
  -d '{"identity":"anonymous","policy":"default","cost":1,"request_id":"http-001"}'
```

REST keys are UTF-8 path text and values use standard Base64. RESP accepts arbitrary binary keys and values. Authenticated HTTP clients send a bearer token. HTTP 429 reports a quota denial and HTTP 503 reports unavailable enforcement.

## Capabilities and limits

- Binary hash map, hand-built LRU list, monotonic TTLs, bounded expiration passes and incremental SCAN.
- Async RESP pipelines, FastAPI, scoped authentication, optional TLS and bounded buffers.
- Checksummed AOF and snapshots with atomic activation. Quota mutations use durable writes under every cache fsync setting.
- Fixed window, sliding log, weighted sliding counter and token bucket with bounded deduplication and separate quota memory.
- Deterministic sharding, ordered replication, offline migration and fenced manual promotion.
- Prometheus, preconfigured Grafana panels and a browser console without administrative write controls.

Multi-key commands require a common owner. Replica reads are absent and the gateway serves authoritative reads from primaries. Membership updates pause the whole cluster. The demo's shared local filesystem and single gateway introduce common failure domains. Logical memory estimates differ from RSS, and long snapshots or heap rebuilds can increase latency. NexusKV implements the documented RESP subset and does not provide consensus, automatic election or cross-shard transactions.

## Operations and verification

```sh
make lint
make test
docker compose logs -f --tail=50
docker compose restart p1 r1
docker compose down
```

See the [failure runbook](docs/OPERATIONS.md) for controlled failure demos, migration, promotion and recovery. Enable scoped credentials using [.env.example](.env.example) before exposing traffic outside the Docker host. See [security](docs/SECURITY.md) for trust assumptions.

[Measured benchmark files](benchmarks/results/) accompany the [methodology and results](docs/BENCHMARKS.md). Run `make bench` to sweep standalone cache durability settings. See [project status](PROJECT_STATUS.md) for the verification report.

[Architecture](docs/ARCHITECTURE.md) · [Protocol](docs/PROTOCOL.md) · [Data structures](docs/DATA_STRUCTURES.md) · [Consistency](docs/CONSISTENCY.md) · [Persistence](docs/PERSISTENCE.md) · [Replication](docs/REPLICATION.md) · [Rate limiting](docs/RATE_LIMITING.md) · [Decisions](docs/ADR.md) · [Interview guide](docs/INTERVIEW_GUIDE.md)
