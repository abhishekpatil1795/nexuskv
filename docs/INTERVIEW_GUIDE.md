# NexusKV interview guide

## Storage and concurrency

1. **Why Python?** Its bytes type, dictionaries, asyncio streams and development tooling support a short engine that is easy to inspect. Serialization and Python CPU overhead eventually cap throughput.
2. **What role does the GIL play?** The design uses an explicit asyncio shard lock, independent of the GIL. A compound read–modify–write is unsafe if coroutines or threads can interleave.
3. **Why asyncio?** Most connections wait on reads and writes. One event loop can service many idle sockets, while threaded persistence keeps blocking filesystem calls off that loop.
4. **How are increments atomic?** The shard holds its lock from numeric read through update and ordered journal append. A concurrent request cannot read the intermediate value.
5. **Which operations can mutate during a read?** A GET can expire a stale key or touch its LRU position. Expiration emits a tombstone effect. LRU read touches are local and ephemeral.
6. **How do MGET and MSET handle multiple owners?** The router precomputes owners and rejects the request before dispatch if they differ. One owner handles the whole command.
7. **What is a dictionary operation's complexity?** Average constant time aside from hashing and occasional resize. Adversarial distributions or resizing can cost more.
8. **What happens when eviction cannot make room?** Store planning computes all needed victims first. If the write still cannot fit, it rejects the write without committing updates or those victims.
9. **Why use a doubly linked list for LRU?** Given a key's node, unlink and append take constant time. The head gives the oldest victim directly.
10. **Why avoid LFU initially?** LFU requires a frequency aging policy and tie-breaking, and can retain previously hot keys after the workload changes. LRU gives a simpler, verifiable baseline.
11. **How does expiration avoid deleting a renewed key?** Every heap record carries a version. Cleanup compares it to the current slot before deleting.
12. **How do you bound stale TTL records?** Rebuild the heap above a ratio threshold. Rebuild cost is linear in slots and can create latency spikes.
13. **What does SCAN guarantee?** It bounds positions inspected per call and supports pagination without a keyspace snapshot. Deleted positions can yield empty pages and restart invalidates cursors.
14. **Why estimate memory?** Logical accounting can decide which writes fit without reading process RSS for every operation. RSS includes allocator arenas, buffers, interpreter and temporary objects.

## Network and reliability

15. **Why both RESP and HTTP?** RESP gives binary-safe persistent pipelines with simple frames. HTTP provides OpenAPI, conventional status codes and integration with application tooling.
16. **How do you handle partial TCP reads?** Read CRLF-delimited headers and lengths with asyncio streams, then read exactly the bounded payload plus terminator.
17. **How does pipelining interact with atomicity?** Commands from one connection execute sequentially and replies preserve order. Other connections may execute between pipeline commands.
18. **What is backpressure here?** The server drains each reply under a deadline before continuing to process that client's pipeline.
19. **How do you handle slow or oversized clients?** Cap active sockets, frame and bulk sizes and HTTP body sizes, and expire incomplete reads.
20. **What distinguishes connection failure from an ambiguous outcome?** Failure to establish or authenticate the connection precedes the protected command. A disconnect after a send leaves a potential server-side commit.
21. **Why shield a shard task?** A caller can disconnect during disk I/O. The shield leaves the shard task holding its lock until the ordered operation completes or fences on failure.
22. **Why frame the AOF?** A version, length, epoch, offset and checksums let recovery detect invalid records and distinguish an incomplete tail.
23. **Why separately checksum the header?** Corruption in a length field could otherwise look like a truncated tail. Recovery validates the length metadata before trusting it.
24. **What does fsync guarantee?** It requests persistence from the filesystem and storage device. The guarantee depends on their behavior, and directory fsync matters when publishing a renamed file.
25. **How does snapshot consistency work?** Capture under the shard lock and publish a pair of fsynced generation files through one atomically replaced manifest.
26. **How do you recover from an interrupted snapshot?** Follow CURRENT. If it still selects the previous generation, the old snapshot and log remain authoritative.
27. **What happens after an AOF tail repair?** Valid earlier records are restored, the incomplete frame is removed, and strict quota state stays unavailable because continuity may be uncertain.

## Distribution and rate limiting

28. **Why consistent hashing?** Adding or removing a shard changes ownership for points in neighboring ring intervals. Stable hashing makes assignments reproducible across processes.
29. **What do virtual nodes accomplish?** Several positions per shard improve expected balance. They do not guarantee equal load or spread a single hot key.
30. **How are ring collisions resolved?** Build in deterministic shard order and probe forward at an occupied token until a free position is found.
31. **Why is migration offline?** Holding the exclusive filesystem fence gives one point of authority while validated new images are staged. There is a deliberate service outage.
32. **Do all nodes need to use the same lock?** Yes. The design relies on every participant honoring one persistent inode on a reliable shared filesystem.
33. **What causes replica lag?** Poll frequency, network delays, backlog size, primary workload and the replica's application and persistence speed all contribute.
34. **How do replica acknowledgements work?** Each pull reports the previously applied offset. Optional acknowledgement mode waits for a fresh offset covering the write and can time out after primary commit.
35. **How do replicas recover a gap?** Any missing sequence forces full resynchronization. Duplicate offsets are skipped. A progress report older than the remaining backlog gets a full image.
36. **Why is epoch checking insufficient to prevent split-brain?** An isolated primary can still serve clients that know its old epoch. The exclusive offline fence prevents promotion while an old participant remains active.
37. **What CAP trade-off is visible?** A partition can make an owning primary unreachable. The gateway rejects affected requests to preserve single authority.
38. **What happens to a hot key?** One primary still owns and serializes all its work. More shards help spread different keys. Spreading one key requires an application-level redesign.
39. **What is the fixed-window boundary effect?** A client can spend the full budget immediately before and after an aligned boundary.
40. **How does sliding-window log differ from its approximation?** The log records accepted arrival times. The counter weights a previous aggregate by overlap, so it cannot see clustering within that previous window.
41. **Why use fixed-point token refill?** Thousandths of tokens and integer milliseconds keep rounding predictable without floating-point accumulation.
42. **What does the monotonic clock protect?** It prevents local elapsed-time logic from jumping with wall-clock corrections. Persisted deadlines still depend on trustworthy UTC at recovery and on other nodes.
43. **What does request deduplication promise?** For a retained ID in the same policy and identity, the service returns the original decision. Retention bounds and lost state limit this guarantee.
44. **Why fail closed when quota memory fills?** Silently evicting active counters would replenish quota. Explicit unavailability preserves enforcement at the expense of accepting requests.
45. **How would you interpret p99 results?** They are observed successful completions from a short closed-loop run. Slow clients reduce offered load, and the generator and service compete for resources on one host.
46. **Where would you look for speedups?** Profile HTTP worker RPC, JSON/Base64 serialization, per-mutation fsync, trace logging, snapshots and the shard lock using measured workload data.
47. **What limits availability of this deployment?** A single gateway, shared host and offline maintenance. Quota continuity after replica-only promotion is deliberately treated as unknown.
48. **Why does quota persistence force fsync?** Losing an acknowledged cache value may be tolerable in a relaxed durability mode. Losing a quota decision can undercount usage and accept requests that should be denied.
