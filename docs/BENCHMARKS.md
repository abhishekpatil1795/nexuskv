# Benchmark methodology

The RESP load generator is asynchronous and uses persistent connections, a fixed seed, configurable concurrency and optional pipeline batches. It seeds cache workloads, discards requests that start during warm-up, and reports successful completions and response latency percentiles through the final drain. Response and transport errors are counted separately from connection failures. Latency measures from batch send to each reply, including head-of-line delay. Error replies do not enter the success percentiles. The client never automatically retries a write.

The included run uses a shared Linux host and Python 3.12. Standalone and clustered trials use local TCP. The cluster consists of six workers and a gateway in separate processes. Trials cover 1, 10, 100, 500 and 1,000 clients and cache fsync policies always, second and os. The main workload mixes SET and GET evenly across 160 keys using 128-byte values and pipeline depth one. Extra trials exercise read-heavy, write-heavy, hot-key, TTL, quota workloads and depth-eight pipelines with 64–1,024 byte payloads. Warm-up and duration vary between the standalone and clustered smoke runs and are recorded in the raw rows. These short trials are suitable for reproducing trade-offs, with run-to-run variance expected.

CPU is percent of one core summed across supplied server PIDs. RSS is the sampled sum for those PIDs, so shared pages may be counted more than once. The loader runs on the same host and competes for CPU and I/O. A closed-loop generator reduces offered load when the service stalls (coordinated omission). Where no requests enter the measured phase, a zero completion count is an inconclusive short trial, not a capacity estimate. Successful p99 says nothing about operations that returned BUSY or timed out. Compare failure counts, samples and throughput together.

```sh
. .venv/bin/activate
scripts/bench-standalone.sh
python benchmarks/cluster_suite.py --out benchmarks/results --extra
python benchmarks/experiments.py --out benchmarks/results
python benchmarks/plot.py benchmarks/results benchmarks/results/figures
```

Use `benchmarks/load.py --help` to target a running service with selected workload, durability, payload, pipeline and server PIDs. Comparable Redis measurements require equivalent hardware, workloads, payloads, pipeline styles, persistence guarantees and topology. No Redis comparison was measured.

The policy experiment replays one seeded arrival and cost trace against an independent exact-window oracle. Fixed window and token bucket have different enforcement goals, so their divergence is descriptive. In the local systems experiment, recovery is timed with AOF-only and snapshot images and a controlled offline migration moves a seeded keyset from one shard to two. Those memory samples are logical byte counts, not RSS.

## Results

Raw JSON and CSV are kept in [benchmarks/results](../benchmarks/results/). PNG figures cover [throughput](../benchmarks/results/figures/throughput.png), [p95 latency](../benchmarks/results/figures/latency.png), [replication lag](../benchmarks/results/figures/replication-lag.png), [memory](../benchmarks/results/figures/memory.png), [policy divergence](../benchmarks/results/figures/accuracy.png), [redistribution](../benchmarks/results/figures/redistribution.png), [migration duration](../benchmarks/results/figures/migration-duration.png) and [recovery](../benchmarks/results/figures/recovery.png).

### Observed mixed workload

Median across two trials at 10 connected clients. p95 is the median of the two trial p95 values.

| Deployment | Cache fsync | Successful ops/s | p95 ms |
| --- | --- | ---: | ---: |
| standalone | always | 1588 | 9.9 |
| standalone | second | 3009 | 4.9 |
| standalone | os | 2718 | 5.8 |
| cluster | always | 194 | 123.1 |
| cluster | second | 222 | 94.0 |
| cluster | os | 128 | 224.9 |

The cluster saturated at higher concurrency. Some 500- and 1,000-client trials spent most of the short measured phase queued, receiving BUSY responses, or timing out. Raw rows preserve those outcomes. The local load charts include successful completions only.

### State and policy experiments

| Keys | AOF recovery (ms) | Snapshot recovery (ms) | Keys moved | Offline migration (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 250 | 5.27 | 1.44 | 56.0% | 45.93 |
| 1000 | 13.43 | 5.03 | 53.4% | 60.61 |
| 4000 | 59.93 | 18.63 | 53.8% | 136.32 |

The exact sliding log matched the independent oracle for all 5,000 requests. Divergence counts for fixed window, sliding counter and token bucket are available in the raw accuracy files.
