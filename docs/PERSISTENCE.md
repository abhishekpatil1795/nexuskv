# Persistence and recovery

A record has a big-endian versioned header (NXK1), unsigned epoch and offset, and payload length. Separate SHA-256 digests cover the header and body. JSON carries resolved effects, Base64 binary fields, absolute expiration timestamps and policy state. A snapshot uses the same framing and records its last included offset.

A journal generation has a snapshot and AOF. While holding the shard lock, the service writes both replacements, fsyncs files and relevant directory entries, then atomically publishes the CURRENT pointer. Recovery opens that selected generation, starts from the snapshot and checks for a contiguous same-epoch AOF tail. It keeps all complete validated records before a partial final frame. It records quota uncertainty durably before truncating that tail. A bad checksum or sequence gap fails startup.

| Cache sync policy | When the primary can acknowledge | Crash exposure |
| --- | --- | --- |
| always | After journal append and fsync. | Acknowledged mutations should survive under a sound filesystem/device. |
| second | After append and flush to kernel buffers. A periodic task targets one second. | Roughly one second under ordinary load, possibly longer under contention, scheduling stalls or device delays. |
| os | After append and flush to kernel buffers. | No finite application-controlled crash loss bound. |
| Strict quota effects | After fsync under every cache setting. | Primary state is durable under the same assumptions as always. Replica-only promotion can still lose unreplicated decisions. |

Clean shutdown requests a final fsync. Disk failures fence the affected shard and report an ambiguous outcome. Local file and directory modes default to 0600 and 0700. LRU restores snapshot recency plus replayed mutations. Reads since the last snapshot are ephemeral. Restarts translate persisted UTC deadlines to the local monotonic clock, so downtime counts against TTL.

```mermaid
flowchart TD
    M["Read CURRENT"] --> S["Verify snapshot and restore offset"]
    S --> A["Verify ordered AOF effects"]
    A --> C{"Frame integrity"}
    C -->|Incomplete final frame| T["Mark quota uncertain and truncate tail"]
    C -->|Corrupt or offset gap| F["Refuse startup"]
    C -->|Valid| U["Apply effect"]
    T --> R["Rebuild metadata and discard expired primary keys"]
    U --> R
```
