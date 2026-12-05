# Algorithms

## The matrix (verbatim from the project plan)

| Algorithm | Memory | Boundary behavior | Measured hazard (from literature) | Use when |
|---|---|---|---|---|
| Check-then-act | O(1) | Race-prone | Over-admits 29% at 64 workers; lockstep error model c·ceil(L/c) − L | Never (negative control only) |
| Optimistic WATCH/MULTI | O(1) | Avoids over-admission | Refuses up to 42% of promised capacity with 10 retries; 12–30× slower than Lua | Never under contention |
| Fixed window (Lua) | O(1) | 2× overshoot at boundary | Cheap, approximate | Low-stakes, high-throughput |
| Token bucket (Lua) | O(1) | 2× overshoot at boundary | Caller-timestamp variant admits only 16% of configured rate at 1s skew; Redis-clock variant exact | Burst-tolerant APIs |
| Sliding-window counter (Lua) | O(1) | Up to 1.66× overshoot | Approximate, weighted | General-purpose default |
| Sliding-window log (Lua) | O(n) | Exact | ~20% slower under steady traffic (sorted-set ops) | Exactness required (billing, quota) |

The literature column is a set of reproduction targets, not our results. Our measured values live in [`RESULTS.md`](RESULTS.md) and are produced by `make bench`.

## Default choice

The default path is the **sliding-window counter**. It is O(1) in memory, tolerates bursts approximately, and its worst-case boundary error (~1.66×) is acceptable for general API protection where a small overshoot is cheaper than an exact per-request log.

The **sliding-window log** is the exactness-critical path. Use it for billing, quota enforcement, and any scope where over-admission is a correctness bug. It costs O(n) memory per key and performs sorted-set operations on every call, so it is slower under steady traffic. That cost is the point: exactness is a deliberate, scoped purchase.

## Why the other algorithms exist here

- **Check-then-act** and **optimistic WATCH/MULTI** are negative controls. They are implemented so the benchmark can reproduce the over-admission and capacity-refusal hazards rather than asserting them from a paper. Do not use them for production admission.
- **Fixed window** is the cheap baseline. It demonstrates the 2× boundary overshoot in a way that is easy to see in a test.
- **Token bucket** is the burst-tolerant option. The Redis-clock variant is exact with respect to the server clock. The caller-clock variant exists only to show why caller-supplied timestamps are untrusted.

## What we measured

| Observation | Our result | Plan target |
|---|---|---|
| Check-then-act over-admission, 64 workers, limit 50 | +28.0% (64 admitted) | 29% |
| Optimistic WATCH/MULTI capacity refusal, 10 retries | 66% refused (17/50 admitted) | up to 42% |
| Sliding-window log exactness, 64 workers | 50/50 exact | exact |
| Redis-clock token bucket, caller 1s behind, 1000 requests | 14.0% admitted | 16% (caller-clock variant) |
| Caller-clock token bucket, same scenario | 10.0% admitted | 16% |

The check-then-act result is close to the plan's negative-control target. Optimistic WATCH/MULTI was worse than the literature target under a 64-worker barrier: correctness was preserved, but only 34% of the promised capacity survived. That is the capacity-refusal hazard in concrete form. The clock-skew experiment shows the caller-clock variant under-admitting to roughly `limit/total`; the Redis-clock variant admitted a little more because it refilled over the run. Both are honest measurements from this machine, not the literature values.

## Clock independence

Every production script calls `redis.call('TIME')`. The service never trusts a caller timestamp. `token_bucket_caller_clock` is a deliberately unsafe variant used by the clock-skew experiment; it is not selectable as the server default.

## Key layout

| Algorithm | Keys |
|---|---|
| Fixed window | `throttle:fixed_window:<key>:<window-bucket>` |
| Token bucket | `throttle:token_bucket:<key>` (hash: `tokens`, `ts`) |
| Sliding-window counter | `throttle:sliding_window_counter:<key>:<bucket>` and `...:<bucket-1>` |
| Sliding-window log | `throttle:sliding_window_log:<key>` (ZSET) and `...:<key>:seq` (counter) |
| Check-then-act | `throttle:check_then_act:<key>:<bucket>` |
| Optimistic WATCH/MULTI | `throttle:optimistic_watch_multi:<key>:<bucket>` |

TTLs are set to twice the window so stale keys expire without a sweeper. The sliding-window log's sequence key has the same TTL as its ZSET.
