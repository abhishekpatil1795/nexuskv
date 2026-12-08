# Résumé project description

**NexusKV | Distributed key-value store and rate limiting engine**  
Python 3.12, asyncio, FastAPI, Docker Compose, Prometheus

- Developed a Redis-inspired RESP2 storage engine with atomic single-shard operations, binary values, TTL expiration and a custom O(1) LRU recency list.
- Implemented versioned consistent hashing, ordered primary–replica synchronization and fenced offline migration and failover across a three-primary, three-replica demo cluster.
- Built four scoped rate-limit algorithms with durable policy state, bounded deduplication and fail-closed handling of uncertain enforcement state.
- Tested concurrent writes, process kills, restart recovery, truncated logs, stale routing and protected quota behavior using Pytest and Hypothesis.
