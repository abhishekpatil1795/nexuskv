# Rate limiting

A trusted registry defines the available policies. A normal credential binds one identity to a set of policy IDs. The calling application must consistently use the policy assigned to its route. Anonymous local traffic can check only the identity anonymous with the default policy. The administrative credential is trusted to address any registered scope.

```mermaid
flowchart TD
    I["Identity, policy, cost and optional request ID"] --> A["Check credential scope"]
    A --> H["Route policy and identity to owner"]
    H --> C{"Authority and quota continuity available?"}
    C -->|No| U["Unavailable"]
    C -->|Yes| K{"ID retained?"}
    K -->|Yes| O["Return its original decision"]
    K -->|No| P["Evaluate policy under shard lock"]
    P --> B{"Fits separate rate memory budget?"}
    B -->|No| U
    B -->|Yes| D["Persist state and return decision"]
```

| Policy | Model | Complexity and accuracy |
| --- | --- | --- |
| Fixed window | One counter in each aligned window. | O(1) model time and space. Can approve twice the limit across a boundary. |
| Sliding log | Deque of accepted timestamps and costs. Expires events at or before now minus the window. | Exact against that clock. Pops amortize over arrivals. Cleanup and denied retry scans can be O(m). The persisted implementation reconstructs and serializes the deque per check, so the end-to-end transition costs O(m) time and O(m) state. |
| Sliding counter | Weight the previous aligned count by interval overlap and add the current count. | O(1) model time and space. Assumes uniform prior arrivals, so clustering can produce early allows or denials. Integer numerators avoid float drift. |
| Token bucket | Capacity-clamped integer quanta, scaled to thousandths of a token. | O(1) model time and space. Bursts spend available tokens. Retry is the rounded-up time to refill the requested units. |

Monotonic ticks anchored to UTC keep in-process quota time steady through wall-clock corrections. Persisted per-identity timestamps bound backwards jumps at restart. Synchronized trustworthy UTC is required when transferring or restoring time-sensitive state. Fixed-window alignment and token refill can shift on nodes with inaccurate clocks.

Each identity/policy keeps up to 64 live request IDs for 30 seconds. A duplicate with the same cost returns the original decision including reset and retry fields. A duplicate with a different cost fails validation. Deduplication lives in the same fsynced effect as quota state and remains subject to replica lag and retention. Waiting beyond retention gives up deduplication. Expired state is dropped only after the policy reaches its empty/full baseline and all dedup IDs expire. A full state budget or dedup table fails closed.

HTTP returns RateLimit-Limit, RateLimit-Remaining and RateLimit-Reset in whole seconds for timing. A denied decision returns 429 with Retry-After. Unavailable enforcement returns 503.
