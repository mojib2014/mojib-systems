# Throttle — rate limiter & distributed lock service

> **Sustained 10,000 RPS at p50 0.66ms / p95 1.08ms / p99 1.80ms** on a 10-core M1 Pro with real Docker Redis. The exact sliding-window log held 50/50 admissions under 64 concurrent workers. The check-then-act negative control reproduced **+28% over-admission**; optimistic WATCH/MULTI refused **66%** of promised capacity.

Throttle is a standalone admission-control service for multiple application instances. It exposes HTTP and gRPC, ships a Go client SDK, implements the full algorithm matrix (including two negative controls), and provides two distributed-lock implementations: a Redlock failure-mode demonstration and a lease + monotonic fencing token safe path.

## 1. Problem

Per-instance in-memory rate limiters do not compose. With N application instances, the effective limit is N × the configured limit, and a request that arrives at two instances can be admitted twice. A shared limiter needs an atomic decision at the data store, a clock it controls, and a documented failure mode when the store is unavailable. Distributed locks have the same problem in a different shape: a TTL-based lock can be held by two processes after a stall, and a naive release can delete the new holder's lock.

Throttle makes these correctness properties testable: no over-admission at any concurrency level, exactness where claimed, no trust in caller timestamps, predictable failover, and a lock primitive that survives a stalled holder.

## 2. Constraints

- **Atomic decision.** No over-admission at any concurrency level. The Lua scripts are the unit of atomicity; the in-process algorithms are for boundary tests only.
- **Exactness where claimed.** The sliding-window log must be exact at window boundaries under 64 concurrent workers.
- **Clock independence.** Production paths never trust caller-supplied timestamps. All time decisions use `redis.call('TIME')`.
- **Failover predictability.** If Redis is unavailable, the service either fails open or fails closed. The choice is configurable (`THROTTLE_FAIL_MODE`) and measured by the chaos test.
- **Lock safety.** Redlock is a demonstration; the recommended path is a short lease plus a monotonic fencing token enforced at the storage write.
- **Reproducibility.** Every number in [`RESULTS.md`](RESULTS.md) is produced by `make bench` against real Redis. Literature figures are reproduction targets, not copied results.
- **Out of scope:** authentication, multi-region replication, a hosted control plane, and a UI.

## 3. Architecture

```mermaid
flowchart LR
  C[Client / Go SDK] -->|HTTP JSON| H[HTTP :8080]
  C -->|gRPC| G[gRPC :9090]
  H --> S[Service]
  G --> S
  S --> L[Redis limiter<br/>Lua scripts, Redis TIME]
  S --> F[FencedLease + GuardedStore]
  S --> R[Redlock 3-node<br/>demonstration only]
  L --> RD[(redis-limiter :6379)]
  F --> RD
  R --> N1[(lock-1 :6381)]
  R --> N2[(lock-2 :6382)]
  R --> N3[(lock-3 :6383)]
```

The transport layer is thin: both HTTP and gRPC call the same `Service`. The service applies the fail mode, records metrics, and delegates to the Redis limiter or lock implementation. The limiter's Lua scripts are atomic and use the Redis clock. The fencing lease and guarded store share the limiter Redis; Redlock uses three independent nodes.

**Failure boundary.** If the limiter Redis is unreachable, `/v1/check` returns the configured fail mode with `degraded=true`; the chaos test measures preserved request rate and latency. If a lock holder stalls past its TTL, the fencing token rejects its late write. If Redlock loses a node, the majority quorum still decides; a stalled holder remains a hazard, which is why Redlock is not the recommended path.

### API

```sh
# admission decision
curl -s localhost:8080/v1/check \
  -H 'content-type: application/json' \
  -d '{"key":"user:42","limit":100,"window_ms":1000,"algorithm":"sliding_window_counter"}'

# fencing lease + guarded write
curl -s localhost:8080/v1/lock/acquire \
  -H 'content-type: application/json' \
  -d '{"name":"job:7","ttl_ms":5000,"kind":"lease"}'
curl -s localhost:8080/v1/lock/write \
  -H 'content-type: application/json' \
  -d '{"name":"job:7","token":17,"state":"running"}'
```

gRPC service: `throttle.v1.Throttle` (`Check`, `AcquireLock`, `ReleaseLock`, `FencedWrite`, `LockState`, `Health`).

## 4. Bench / eval method

`make bench` runs the committed harness in `cmd/bench` against real Docker Redis:

- 64 load-generator workers, staggered phases to avoid a synthetic thundering herd.
- 500ms warmup per point, 2s measured, 3 runs per point; the table reports the median.
- Per-key limit set high so the matrix measures admission cost rather than denial behavior.
- Latency measured around the full Lua/round-trip call.
- Overshoot: 64 workers released from a barrier, one attempt each, limit 50, 10s window.
- Clock skew: 1000 sequential requests with the caller timestamp fixed one window behind Redis.
- Environment (Go version, CPU, OS, host, git SHA, Redis address) is captured by the harness and written into `RESULTS.md`.

Reproduce from a fresh clone:

```sh
docker compose up -d
make -C throttle bench
```

The raw JSON run is written under `throttle/results/` (gitignored); the committed summary is `RESULTS.md`.

## 5. Numbers

Full table, environment, and variance notes: [`RESULTS.md`](RESULTS.md). Highlights from the committed run:

| Algorithm | 10k RPS achieved | p50 | p95 | p99 |
|---|---:|---:|---:|---:|
| fixed_window | 10,001 | 0.641 ms | 1.048 ms | 1.837 ms |
| token_bucket | 10,002 | 0.668 ms | 1.127 ms | 2.187 ms |
| sliding_window_counter (default) | 10,000 | 0.662 ms | 1.079 ms | 1.800 ms |
| sliding_window_log (exact) | 10,001 | 0.670 ms | 1.123 ms | 1.816 ms |

Concurrency overshoot (64 workers, limit 50):

| Algorithm | Admitted | Over-admission |
|---|---:|---:|
| fixed_window | 50 | +0.0% |
| token_bucket | 50 | +0.0% |
| sliding_window_counter | 50 | +0.0% |
| sliding_window_log | 50 | +0.0% |
| check_then_act (negative control) | 64 | **+28.0%** |
| optimistic_watch_multi (negative control) | 17 | **−66.0%** |

Clock skew (1000 requests, limit 100/1s, caller clock one window behind):

| Variant | Admitted | Rate |
|---|---:|---:|
| token_bucket (Redis clock) | 140 | 14.0% |
| token_bucket_caller_clock (negative control) | 100 | 10.0% |

Chaos / failure evidence (`make chaos`, 5s Redis pause, fail-open, 100ms Redis timeout; `make chaos-long` runs the plan's 30s variant):

| Scenario | Result |
|---|---|
| Redis paused | 49/49 requests served (100%), all `degraded=true`, p50 102ms, p99 115ms |
| Fenced lease after TTL expiry | stale token write rejected |
| Redlock naive release | new holder's lock deleted (hazard reproduced) |

## 6. Trade-offs

The default is the **sliding-window counter**: O(1) memory, approximate, and cheap enough to sustain 10k RPS. The **sliding-window log** is the exactness-critical path; it costs O(n) memory per key and sorted-set operations per call, and is still fast at this scale. That is the deliberate purchase: exactness is scoped, not global.

The negative controls are the point of the project. Check-then-act over-admitted by 28% at 64 workers, close to the plan's 29% target. Optimistic WATCH/MULTI refused 66% of capacity under the same barrier, worse than the plan's 42% target; the retry budget is the trade-off, and this run shows why "correct but refuses capacity" is still a failure under contention. The Redis-clock token bucket ignored a skewed caller timestamp; the caller-clock variant trusted it and admitted only 10% of requests. That is the measured case for never trusting caller time.

For locking, Redlock is included to reproduce the failure mode, not to recommend it. A stalled holder can overlap with a new holder after TTL expiry. The lease + fencing token makes the stale holder harmless at the write site. The cost is that every downstream write must carry and enforce the token; a token that stops at the lock boundary buys nothing.

## 7. What's next

- Authentication and per-tenant keys for the HTTP/gRPC surfaces.
- Committed Prometheus scrape config and Grafana dashboard for the metrics already exposed at `/metrics`.
- A separate HTTP/gRPC load test so the transport hop is measured, not assumed.
- Idle-key eviction for the in-memory reference limiters (Redis keys already TTL out).
- Multi-region Redis strategy and a documented consistency trade-off.
- The 3–5 minute terminal demo video required by the production gate.

## Algorithm matrix (verbatim from the project plan)

| Algorithm | Memory | Boundary behavior | Measured hazard (from literature) | Use when |
|---|---|---|---|---|
| Check-then-act | O(1) | Race-prone | Over-admits 29% at 64 workers; lockstep error model c·ceil(L/c) − L | Never (negative control only) |
| Optimistic WATCH/MULTI | O(1) | Avoids over-admission | Refuses up to 42% of promised capacity with 10 retries; 12–30× slower than Lua | Never under contention |
| Fixed window (Lua) | O(1) | 2× overshoot at boundary | Cheap, approximate | Low-stakes, high-throughput |
| Token bucket (Lua) | O(1) | 2× overshoot at boundary | Caller-timestamp variant admits only 16% of configured rate at 1s skew; Redis-clock variant exact | Burst-tolerant APIs |
| Sliding-window counter (Lua) | O(1) | Up to 1.66× overshoot | Approximate, weighted | General-purpose default |
| Sliding-window log (Lua) | O(n) | Exact | ~20% slower under steady traffic (sorted-set ops) | Exactness required (billing, quota) |

**Default choice:** sliding-window counter for the default path, sliding-window log for exactness-critical scopes. Details and key layout: [`ALGORITHMS.md`](ALGORITHMS.md). Locking decision and failure-mode evidence: [`LOCKING.md`](LOCKING.md). Operations: [`RUNBOOK.md`](RUNBOOK.md).

## Failure-mode table

| Failure | Mechanism | Control |
|---|---|---|
| Redis unavailable | Lua call errors | Configurable fail-open/fail-closed; measured by `make chaos` |
| Caller clock skew | Caller-supplied timestamp | Redis `TIME` only; caller-clock variant is a negative control |
| Over-admission under concurrency | Non-atomic read/write | Lua atomicity; check-then-act is the negative control |
| Stalled lock holder | TTL expiry + resumed process | Monotonic fencing token enforced at write |
| Redlock false release | Unconditional `DEL` | Value-checked release + fencing; Redlock is a demo |
| Hot key | All traffic on one key | O(1) counter default; O(n) log scoped to exactness-critical keys |

## Production gate (A.6)

- [x] `make bench` reproduces `RESULTS.md` on a fresh clone against real Redis.
- [x] README has the seven-section structure.
- [ ] 3-minute terminal demo video published.
- [x] Chaos test committed and runnable (`make chaos`).

## Cross-link

Rate limiting for the **Hybrid Retrieval Sidecar** API (project 3) is provided by Throttle. The Clinical Trial Event Ledger (project 2) uses the same reproducibility and failure-mode conventions defined in the monorepo [`README-TEMPLATE.md`](../README-TEMPLATE.md).

## Quick start

```sh
# from the repo root
docker compose up -d
make -C throttle test
make -C throttle run     # HTTP :8080, gRPC :9090
make -C throttle bench
make -C throttle chaos
```
