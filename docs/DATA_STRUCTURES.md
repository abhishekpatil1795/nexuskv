# Data structures and complexity

Let n be slots, e expiring slots, h heap records, k command keys, v ring points and b bytes of payload. Hashing and transport copies also cost O(b).

| Structure | Selection and operation | Cost and edge cases |
| --- | --- | --- |
| Hash map | Maps binary keys to entries and metadata. A tree adds sorted range queries beyond the protocol. | Average O(1) lookup and write before TTL/eviction work. O(n) space. Resizing and pathological collisions can cost more. |
| Doubly linked LRU with hash index | Direct references unlink, append and locate victims from the head. A list alone would search linearly. LFU needs aging and tie-breaks. | O(1) touch/remove and O(victims) eviction planning plus request keys skipped. O(n) links. An oversized compound write does not partially evict victims. |
| Expiration heap with versions | Earliest deadlines first. Stale versions let amendments avoid searching the heap. A timing wheel would trade granularity for bucket simplicity. | O(log h) push/pop and O(1) lazy check. Ratio-triggered rebuild O(n). Space O(e + stale). |
| Sparse scan positions | Monotonic insertion IDs avoid a whole-map copy or retained connection cursor. A tree would skip gaps at greater mutation cost. | O(count) per call and O(n) metadata. Gaps are traversed numerically without memory tombstones. |
| BLAKE2b ring | Sorted virtual points plus binary search. Modulo sharding moves more unaffected keys when shard count changes. | O(log v) route after hashing, O(v log v) build, O(v) space. Collision probing is deterministic. |
| AOF records | Resolved JSON effects and checksum validation, with safe Base64 for binary data. | O(record bytes) append/replay plus fsync. Bytes and record count dominate. |
| Replica backlog deque | Drop oldest effects under a byte bound. A list would shift elements. | O(1) append and pop per effect. Pull walks the bounded queue. Old offsets need a full image. |
| Quota map, expiry heap, request-ID records | Keeps rate state separate from cache LRU and deactivates only expired state. | O(1) average lookup and O(log h) schedule plus [algorithm costs](RATE_LIMITING.md). |

| Commands | Cost excluding serialization, transport and disk |
| --- | --- |
| PING, GET, EXIST(S), TTL, PTTL | O(1) per key. Access can cause a lazy deletion. |
| SET, SETNX, DEL, INCR, DECR, EXPIRE, PEXPIRE, PERSIST | O(1) per key before TTL heap pushes, LRU eviction and periodic rebuild. |
| MGET, MSET | O(k) plus routing O(k log v) and key-specific writes. |
| SCAN | O(count) on one shard per call. |
| INFO | O(1) per shard. |
| DBSIZE | O(cleanup budget × log h) worst case per shard. |
| RATE_LIMIT | See [algorithm costs](RATE_LIMITING.md). |

```mermaid
flowchart LR
    Index["Hash index"] -.lookup.-> B["Recently used"]
    A["Head"] <--> B <--> C["Tail"]
    A --> V["Next eviction candidate"]
    U["Touch"] --> T["Unlink and move node to tail"]
```

```mermaid
flowchart TD
    S["TTL write"] --> H["Push deadline, version and key"]
    U["Renew"] --> N["Push successor version"]
    T["Bounded sweep or lazy lookup"] --> V{"Due and current version?"}
    V -->|Yes| D["Delete and journal tombstone"]
    V -->|Stale| X["Ignore stale heap record"]
    H --> R["Rebuild on stale ratio threshold"]
```

Cache accounting estimates key, value and metadata. Rate state accounts for serialized policy state and per-identity overhead. RSS includes Python object and allocator overhead, socket buffers and dependencies. Snapshot capture also uses temporary memory.
