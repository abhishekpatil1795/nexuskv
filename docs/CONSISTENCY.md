# Consistency and partitions

One configured primary per shard serializes operations under an asyncio lock. Successful authoritative operations on that shard have a serial execution order. A timeout after dispatch can leave the caller uncertain. Multi-key atomicity ends at one shard and cluster-level scans/status combine independent shard observations.

| Condition | Behavior |
| --- | --- |
| Primary unreachable | Commands for affected keys and policies return UNAVAILABLE. Other primaries can continue. |
| Replica unreachable | Asynchronous mode continues. Acknowledgement mode can commit locally and still return UNAVAILABLE on timeout. |
| Delayed or duplicate effects | Lag is observable and already applied offsets are ignored. |
| Missing or reordered effects | Replica rejects a gap and requests a full image. |
| Rejoining node | Reads the current fenced membership and starts with its configured role and epoch. |
| Stale router or replication stream | Workers reject mismatched versions or epochs. An active old primary continues holding the filesystem fence and blocks promotion. |
| Uncertain rate state | Checks fail closed until verified recovery or a conservative quota reset. |

During a partition NexusKV gives up availability for keys that cannot reach their authority. This is the consistency/availability trade-off under a partition. Healthy shards may remain available. The demo shares a filesystem and gateway and does not prove safety across arbitrary multi-host faults.

Primary memory mutation, primary durable persistence, replica application, and replica disk persistence are separate milestones. The primary appends before releasing the shard lock. Cache fsync settings control when that acknowledgement is durable. The replica reports applied offsets after journal append. Strict quota state always fsyncs before acknowledgement on both persistent participants.
