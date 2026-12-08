# Replication and failover

A configured replica polls with membership version, epoch, node ID and its latest applied offset. The primary replies with a complete image for a fresh replica or exhausted backlog, or sends an ordered batch of newer effects. Replica acknowledgements are carried by subsequent pulls. Successful pulls update heartbeat timestamps and lag. Replicas reject offset gaps and stale epochs and ignore duplicate effects.

```mermaid
sequenceDiagram
    participant P as Primary
    participant R as Replica
    R->>P: Fresh pull with version and epoch
    P-->>R: Full image at offset N
    R->>R: Validate and durably install image
    R->>P: Pull and acknowledge offset N
    P-->>R: Effects N+1 through K
    R->>R: Apply effects and append to journal
    R->>P: Pull and acknowledge offset K
```

Asynchronous mode acknowledges primary writes independently of replication. Optional acknowledgement mode commits locally, releases the shard lock and waits up to two seconds for a fresh replica applied offset. Replica durability depends on the replica's disk policy. Full images and quota state force an fsync.

```mermaid
flowchart TD
    O["Stop gateway and workers"] --> F{"Exclusive common fence acquired?"}
    F -->|No| R["Refuse promotion"]
    F -->|Yes| C{"Recover source"}
    C -->|Verified primary journal| D["Stage new roles from authoritative state"]
    C -->|Explicit replica-only| Q["Stage replica bytes and block quota checks"]
    D --> V["Commit version and new epoch"]
    Q --> V
    V --> S["Restart with current roles"]
```

Epoch checks reject stale traffic. An exclusive flock on the shared persistent inode proves no cooperating live process can still serve under the previous config. Every active gateway and worker holds a shared lock for its lifetime. Independent volumes would defeat the fence. Asynchronous replica-only promotion may lose acknowledged cache writes. See the [recovery runbook](OPERATIONS.md).
