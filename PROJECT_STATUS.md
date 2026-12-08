# NexusKV project status and verification

## Implementation plan and milestones

1. **A · Single node.** Build the binary hash-map engine, command grammar, TCP server, TTL and LRU, ordered persistence and quota algorithms. Verify with deterministic clocks and atomic operations.
2. **B · Distributed.** Route through a versioned consistent hash ring. Replicate resolved effects. Stage and validate offline migration and promotion under the common filesystem fence.
3. **C · Portfolio.** Integrate authentication, REST, SDK, CLI, dashboards, Docker, CI, benchmarks, operations docs and interview preparation. Verify the paths and record measured limitations.

The per-shard lock is the atomicity boundary. Multi-key commands require a common owner. An acknowledged primary mutation reflects configured cache durability, while quota mutations always fsync. Replica acknowledgement is an independent applied-offset guarantee. Key risks and treatment are covered in [consistency](docs/CONSISTENCY.md), [persistence](docs/PERSISTENCE.md), [replication](docs/REPLICATION.md) and [security](docs/SECURITY.md).

## Implemented and checked

| Milestone | Verification |
| --- | --- |
| A | Binary reads and writes, integer validation, no-lost-update increments, SETNX, pipelining, TTL renewal and clock correction, LRU invariants, memory rejection, crash-tail recovery, checksum rejection, snapshot interruption and durable quota state. |
| B | Distribution and movement, stale routing, cross-shard rejection, full/incremental replica synchronization, duplicate and gap handling, ack timeout, interrupted migration, promotion fencing and conservative quota reset. The process integration test kills an actual primary and replica, confirms affected traffic fails, restarts both, and verifies durable data and resumed synchronization. |
| C | Authenticated REST and scoped quota, HTTP statuses and headers, SDK ambiguity handling, CLI and monitoring endpoints, desktop/mobile Chromium dashboard smoke, Compose configuration, Docker core deployment and benchmark files. |

- **Tests:** 52 passed on Python 3.12.14. Coverage was 77% overall. Store, LRU, command execution, journal, RESP codec, rate algorithms and rate state each reached at least 90%. Service startup and operational branches account for a substantial share of the uncovered code.
- **Static checks:** Ruff lint, Ruff formatting and mypy passed.
- **Docker:** The image built and all three primaries, three replicas and the gateway reported healthy in Compose. The distributed and standalone images passed the cross-interface smoke check, and Chromium rendered all six cluster nodes. The full nine-container deployment attempt exhausted disk on this machine's Docker storage setup while creating containers. Prometheus and Grafana provisioning are included and the full-stack startup check is configured in CI. A simultaneous monitoring-stack boot was not verified in this environment.
- **Benchmarks:** Standalone and three-shard results cover all cache durability settings and up to 1,000 connection attempts. Short saturated trials with few or no successful responses are identified in the raw data and explained in the report. No Redis performance comparison was measured. JSON, CSV and eight PNG graphs are included.
- **Docs:** Protocol, architecture, operations, consistency, persistence, replication, data structures, security, rate limiting, decisions, benchmarking, a 48-question interview guide and a résumé description.

## Operating limitations

The demo uses one physical host, a shared Linux filesystem fence and one gateway. Migration and promotion pause service. Asynchronous replication can lose updates during replica-only promotion, which keeps strict rate checks unavailable. These limitations shape the runbook and test expectations. The remaining environment-specific check is a complete default Compose boot, including Prometheus scraping and Grafana's provisioned panels, on a host with sufficient Docker storage.
