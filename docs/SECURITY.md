# Security threat model

Untrusted clients may send malformed frames, slow uploads, oversized values, incorrect credentials or attempts to consume another identity's quota. The gateway authenticates tokens with constant-time byte comparison, checks framing, request sizes and scope, bounds socket and RPC concurrency, and drains replies with a deadline. API and worker logs omit access logs, credentials and stored values. Worker commands recheck version, epoch and ownership.

| Boundary | Control and assumption |
| --- | --- |
| Ingress | TCP and HTTP bind to loopback by default. For remote use, enable authentication and TLS or a trusted private ingress. |
| TLS | Pass both TLS certificate and key to a listener. The SDK accepts an SSLContext and CLI supports a CA file. Internal RPC selects HTTP or HTTPS using trusted membership URLs. |
| Administration | Separate environment-supplied admin token, shared snapshot throttle and offline OS-authorized maintenance. No failure simulation endpoint. |
| Workers | Private network, non-root containers and shared generated credential. The credential authorizes worker network calls and must stay within the trusted cluster. |
| Persistence | Private files, integrity-checked JSON, directory fsync and shared filesystem fencing. Checksums detect damage and do not authenticate malicious filesystem edits. |
| Cache tenancy | Client tokens scope quota identity and policy. KV commands share one cache namespace. |
| Availability | Buffers and state budgets bound common resource pressure. Process RSS also includes temporary images, allocator overhead and outstanding I/O. Use host resource limits where required. |

Health and Prometheus routes are readable on the gateway interface. Treat metrics access as topology access. The Grafana demo offers loopback anonymous viewer access. The web console holds an entered token only in page memory. Deploy encrypted transport for any route that carries secrets across an untrusted network.
