# System architecture

The core owns the storage structures, command grammar, shard transaction boundary and clock abstraction. The protocol and TCP modules handle RESP and connection lifecycle. The cluster package owns versioned routing, worker RPC, replication polling and offline maintenance. Persistence owns the journal format and generation switches. The rate-limit package owns policy math and enforcement state. FastAPI, security, monitoring, CLI and SDK are shallow modules with compact responsibilities.

Standalone execution supplies a local shard to the same router used by the gateway. In distributed mode the gateway validates the shape, derives the owner and sends an authenticated versioned RPC. The worker checks version, epoch, ownership and access scope again.

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant P as Owning primary
    participant D as Journal
    C->>G: RESP or HTTP
    G->>G: Authenticate and select owner
    G->>P: Command with version and epoch
    P->>P: Lock shard and apply resolved changes
    opt State changed
        P->>D: Append ordered record
        D-->>P: Complete configured persistence step
    end
    P->>P: Release lock
    opt Replica acknowledgement configured
        P->>P: Await applied offset with deadline
    end
    P-->>G: Reply or explicit error
    G-->>C: RESP or JSON
```

A shard lock covers lazy expiration, LRU touches, quota decisions and mutation ordering. Expensive disk calls run outside the event loop in a thread while this lock protects the shard. The shard task survives caller cancellation. Other shards continue to run. Each TCP connection drains its reply before executing the next frame. RPC and ingress caps bound work in progress.
