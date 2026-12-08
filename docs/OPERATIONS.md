# Operations runbook

## Controlled local failure demonstration

Start the Compose stack and check status. Kill only a named container in your local demo. The pytest process test does the same with private disposable subprocesses.

```sh
docker compose up --build -d --wait
curl -fsS http://127.0.0.1:3000/v1/cluster/status
docker compose kill r1
curl -fsS http://127.0.0.1:3000/v1/cluster/nodes
docker compose start r1
docker compose kill p1
curl -sS -i http://127.0.0.1:3000/health/ready
docker compose start p1
```

A replica failure leaves its primary available in asynchronous mode. In acknowledgement mode, requests may commit locally before timing out. Killing a primary causes its affected keys and quota checks to return unavailable. Restart uses its journal and the replica reconnects. Choose disposable test keys and avoid routing users to the demo while injecting failures.

## Fenced manual failover

The shared state volume houses the cluster lock, membership manifest and per-version node generations. Authorized maintenance runs in a one-off service container using the same volume. The exclusive lock will fail if any gateway or worker is still active. Leave monitoring containers running if desired.

```sh
docker compose stop gateway p1 p2 p3 r1 r2 r3
docker compose run --rm --no-deps gateway --state /state --settings /config/settings.json promote s1
docker compose up -d --wait
```

Normal promotion reads the old primary's validated journal, copies its image into the new epoch and swaps roles. If the old primary's disk is unusable, use `promote s1 --replica-only` while fenced. This may drop unreplicated cache writes. Quota checks for that shard remain unavailable. The recovered image and all old versions stay on disk.

A conservative reset is available with `resume-rate s1` from the same fenced one-off command after at least 48 hours and 35 seconds from the recorded block. This exceeds twice the largest configured window, maximum token refill horizon and dedup retention, with a skew margin. It assumes trustworthy UTC throughout the interval. The reset preserves cache data and clears the affected quota image in a new epoch. If time continuity is uncertain, keep enforcement closed. A standalone repair without an authoritative backup requires provisioning a new state directory after equivalent offline review and downtime.

## Offline rebalance

Create a candidate JSON file under configs with a version exactly one higher than the running membership. Register or remove workers in that file and coordinate the Compose service list or worker URLs before restart. Restart always reads the durable active manifest. The seed config only initializes an empty cluster.

```sh
docker compose stop gateway p1 p2 p3 r1 r2 r3
docker compose run --rm --no-deps gateway --state /state --settings /config/settings.json migrate /config/candidate.json
docker compose up -d --wait
```

```mermaid
flowchart LR
    K["Hash key"] --> B["Binary search sorted virtual tokens"]
    B --> W["Wrap past final token"]
    W --> O["Resolve logical shard and current primary"]
```

```mermaid
flowchart TD
    P["Stop participants and acquire exclusive fence"] --> C["Read old and next membership"]
    C --> T["Redistribute KV, deadlines and quota state"]
    T --> S["Stage both copies and validate readback"]
    S --> F["Durably publish new manifest"]
    F --> R["Restart and release maintenance outage"]
    S -->|Interrupted| A["Old manifest still authoritative"]
```

Out-of-budget or corrupted source data aborts before commit. After interruption, inspect the active version in membership.json before retrying. If the old version is active, rerun the same next-version operation after fixing the cause. The command preserves any orphaned staged image. If the new version is active, start the listed roles and verify status. To reverse a committed layout, submit a new higher version with the previous topology so post-commit writes are migrated too. Retain old data until validation and backup complete. Remove unreferenced generations manually during stopped maintenance once retention is satisfied.

## Monitoring

The browser console shows readiness, per-shard distribution, throughput, mean latency, logical memory, quota decisions and replication lag. The preconfigured Grafana datasource targets Prometheus inside Compose. Useful queries include:

```promql
sum(rate(nexuskv_command_total[1m]))
histogram_quantile(0.50, sum by (le) (rate(nexuskv_request_duration_seconds_bucket[1m])))
histogram_quantile(0.95, sum by (le) (rate(nexuskv_request_duration_seconds_bucket[1m])))
histogram_quantile(0.99, sum by (le) (rate(nexuskv_request_duration_seconds_bucket[1m])))
nexuskv_replication_lag
nexuskv_recovery_seconds
```

The node availability gauge distinguishes an unreachable worker from a synchronizing reachable replica. Check heartbeat age and lag alongside status. Gateway readiness reports reachability of all primaries and does not mean every quota scope is enforceable. Docker volumes persist across down and stop. Removing volumes deletes stored data.
